// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"strings"

	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/tcell/v2"
)

const (
	maxFlowRows = 10
	flowIndent  = 7 // "FLOWS  "
	weightW     = 6
	unknownAbbr = "?"
	doubt       = "?" // ends the name of a source that is not the member it is spelled like
	minPrefix   = 2   // fewest characters of a cluster name in the flows line
)

// flowsHeight is the rows the flows section would like, and the fewest that
// are worth showing at all.
func (r *renderer) flowsHeight() (want, least int) {
	n := len(r.s.Flows)
	switch {
	case len(r.s.Lanes) == 0:
		return 0, 0
	case r.mode == Compact:
		return 1, 1
	case n == 0:
		return 2, 2
	case r.matrixFits():
		return 2 + min(len(r.sources()), maxFlowRows+2), 3
	}

	return 2 + min(n, maxFlowRows), 3
}

// flows draws the section in h rows from y: a blank row, then the content.
func (r *renderer) flows(y, h int) {
	switch {
	case r.mode == Compact:
		r.flowLine(y)
	case len(r.s.Flows) == 0:
		r.text(r.x0, y+1, "FLOWS", r.fg(r.p.Header))
		r.text(r.x0+flowIndent, y+1, "none observed", r.fg(r.p.Dim))
	case r.matrixFits():
		r.matrix(y+1, h-1)
	default:
		r.flowList(y+1, h-1)
	}
}

// flowList is one row per flow, busiest first.
func (r *renderer) flowList(y, h int) {
	st, dim := r.fg(r.p.Header), r.fg(r.p.Dim)
	fw := 3
	for _, f := range r.s.Flows {
		fw = max(fw, width(r.from(&f)), width(r.name(f.To)))
	}
	fw = min(fw, 16)
	x := r.x0 + flowIndent
	wx := x + 2*fw + 3 + 2
	rx := wx + weightW + 2

	r.text(r.x0, y, "FLOWS", st)
	r.fit(x, y, 2*fw+3, "src → dst", st)
	r.right(wx, y, weightW, "weight", st)
	r.right(rx, y, rpsW, "rps", st)

	rows := h - 1
	shown := r.s.Flows
	if len(shown) > rows {
		shown = shown[:max(rows-1, 0)]
	}
	for i, f := range shown {
		row := y + 1 + i
		r.fit(x, row, fw, r.from(&f), r.fg(r.fromColor(&f)))
		r.text(x+fw, row, " → ", dim)
		r.fit(x+fw+3, row, fw, r.name(f.To), r.fg(r.p.lane(f.To)))
		r.right(wx, row, weightW, percent(f.Weight), r.fg(r.p.Fg))
		r.right(rx, row, rpsW, rate(f.RPS), r.fg(r.p.Fg))
		note := ""
		if f.Source == flow.SourceMember && f.From != f.To {
			note = "east-west"
		}
		if f.Stale {
			note = strings.TrimPrefix(note+" · stale", " · ")
		}
		if note != "" {
			st := dim
			if f.Stale {
				st = r.fg(r.p.Pending)
			}
			r.fit(rx+rpsW+2, row, r.end-(rx+rpsW+2), note, st)
		}
	}
	if more := len(r.s.Flows) - len(shown); more > 0 && rows > 0 {
		r.text(x, y+1+len(shown), "… "+plural(more, "more flow"), dim)
	}
}

// from is how the source of a flow is shown, see labelSources.
func (r *renderer) from(f *flow.Flow) string {
	return r.src[srcKey{f.Source, f.From}]
}

// labelSources words every source of the flows, once. A member is shown as its
// lane is. Whatever else sends traffic is marked, when it is ambiguous, or when
// its words are those of a lane, as displayed, or of another source: reading
// it as that is the mistake. Nothing downstream goes by the words.
func (r *renderer) labelSources() {
	r.src = map[srcKey]string{}
	count := map[string]int{}
	taken := map[string]bool{}
	for _, l := range r.label {
		count[l]++
		taken[l] = true
	}
	words := func(k srcKey) string {
		if k.kind == flow.SourceUnknown {
			return flow.UnknownSource
		}

		return k.name
	}
	var others []srcKey
	for i := range r.s.Flows {
		k := srcKey{r.s.Flows[i].Source, r.s.Flows[i].From}
		if _, ok := r.src[k]; ok {
			continue
		}
		if k.kind == flow.SourceMember {
			r.src[k] = r.name(k.name)
			continue
		}
		r.src[k] = ""
		others = append(others, k)
		count[words(k)]++
	}
	for _, k := range others {
		t := words(k)
		if k.kind == flow.SourceAmbiguous || count[t] > 1 {
			t += doubt
		}
		for taken[t] {
			t += doubt
		}
		taken[t] = true
		r.src[k] = t
	}
}

// label is a name that is shortened, with the kind of what it names.
type label struct {
	kind flow.SourceKind
	text string
}

func (r *renderer) fromColor(f *flow.Flow) tcell.Color {
	if f.Source != flow.SourceMember {
		return r.p.Fg
	}

	return r.p.lane(f.From)
}

// srcKey tells a source from another: a mesh ID may be spelled like a member.
type srcKey struct {
	kind flow.SourceKind
	name string
}

func (r *renderer) srcName(k srcKey) string { return r.src[k] }

type edgeKey struct {
	from srcKey
	to   string
}

// sources lists who sends traffic: members first in lane order, then the
// rest by how much they send.
func (r *renderer) sources() []srcKey {
	seen := map[srcKey]bool{}
	for i := range r.s.Flows {
		seen[srcKey{r.s.Flows[i].Source, r.s.Flows[i].From}] = true
	}
	var out []srcKey
	for i := range r.s.Lanes {
		if k := (srcKey{flow.SourceMember, r.s.Lanes[i].Cluster.Name}); seen[k] {
			out = append(out, k)
			delete(seen, k)
		}
	}
	for i := range r.s.Flows {
		if k := (srcKey{r.s.Flows[i].Source, r.s.Flows[i].From}); seen[k] {
			out = append(out, k)
			delete(seen, k)
		}
	}

	return out
}

// matrixCols is the width of the column of sources, and of one for each lane.
func (r *renderer) matrixCols() (fw int, widths []int) {
	fw = 4
	for _, s := range r.sources() {
		fw = max(fw, width(r.srcName(s)))
	}
	fw = min(fw, 16)
	widths = make([]int, len(r.s.Lanes))
	for j := range r.s.Lanes {
		widths[j] = max(width(r.name(r.s.Lanes[j].Cluster.Name))+2, 5) + 2
	}

	return fw, widths
}

// matrixFits is true when the matrix is wanted and every column of it is on
// screen: there is no scrolling sideways, and a column that is cut off would
// be a destination whose weights can't be read.
func (r *renderer) matrixFits() bool {
	if r.mode != Wide || len(r.s.Flows) == 0 {
		return false
	}
	fw, widths := r.matrixCols()
	used := r.x0 + flowIndent + fw + 2
	for _, w := range widths {
		used += w
	}

	return used <= r.end
}

// matrix is the weight of each source to each destination.
func (r *renderer) matrix(y, h int) {
	st, dim := r.fg(r.p.Header), r.fg(r.p.Dim)
	srcs := r.sources()
	fw, widths := r.matrixCols()
	x := r.x0 + flowIndent

	weights := map[edgeKey]flow.Flow{}
	for _, f := range r.s.Flows {
		weights[edgeKey{srcKey{f.Source, f.From}, f.To}] = f
	}

	r.text(r.x0, y, "FLOWS", st)
	r.fit(x, y, fw, "from", st)
	cx := x + fw + 2
	for j := range r.s.Lanes {
		name := r.name(r.s.Lanes[j].Cluster.Name)
		r.right(cx, y, widths[j], "→ "+name, st)
		cx += widths[j]
	}

	rows := h - 1
	if len(srcs) > rows {
		srcs = srcs[:max(rows, 0)]
	}
	for i, s := range srcs {
		row := y + 1 + i
		r.fit(x, row, fw, r.srcName(s), r.fg(r.fromColor(&flow.Flow{From: s.name, Source: s.kind})))
		cx = x + fw + 2
		for j := range r.s.Lanes {
			dst := &r.s.Lanes[j]
			text, style := none, dim
			switch f, ok := weights[edgeKey{s, dst.Cluster.Name}]; {
			case ok:
				text, style = percent(f.Weight), r.fg(r.p.Fg)
				if f.Stale {
					// A flow of a lane that is not read now: what it was.
					text, style = "~"+text, r.fg(r.p.Pending)
				}
			case !hasInbound(dst):
				text = "n/a"
			}
			r.right(cx, row, widths[j], text, style)
			cx += widths[j]
		}
	}
}

// hasInbound reports whether the lane measures requests, so that the absence
// of a flow into it means something.
func hasInbound(l *flow.Lane) bool {
	return l.State.HasData() && (l.Basis == flow.BasisRequests || l.Basis == flow.BasisIngress)
}

// flowLine squeezes the flows into one row, with short names.
func (r *renderer) flowLine(y int) {
	dim := r.fg(r.p.Dim)
	x := r.text(r.x0, y, "flows: ", dim)
	if len(r.s.Flows) == 0 {
		r.text(x, y, "none observed", dim)
		return
	}
	names := make([]label, 0, 2*len(r.s.Flows))
	for _, f := range r.s.Flows {
		names = append(names, label{f.Source, r.from(&f)}, label{flow.SourceMember, r.name(f.To)})
	}
	short := shortNames(names)
	var parts []string
	for _, f := range r.s.Flows {
		w := percent(f.Weight)
		if f.Stale {
			w = "~" + w
		}
		parts = append(parts, short[label{f.Source, r.from(&f)}]+"→"+short[label{flow.SourceMember, r.name(f.To)}]+" "+w)
	}
	r.fit(x, y, r.end-x, strings.Join(parts, "  "), r.fg(r.p.Fg))
}

// shortNames gives each name its shortest prefix, of at least two characters,
// that no other name starts with: us-east and us-west become us-e and us-w
// while eu-west stays eu. A name that begins another keeps all of itself.
func shortNames(names []label) map[label]string {
	var (
		uniq  []label
		runes [][]rune
	)
	seen := map[label]bool{}
	out := map[label]string{}
	for _, n := range names {
		switch {
		case n.kind == flow.SourceUnknown:
			out[n] = unknownAbbr
		case !seen[n]:
			seen[n] = true
			uniq = append(uniq, n)
			runes = append(runes, []rune(n.text))
		}
	}

	for i, n := range runes {
		k := min(minPrefix, len(n))
		for ; k < len(n); k++ {
			if !sharesPrefix(runes, i, n[:k]) {
				break
			}
		}
		short := string(n[:k])
		// The mark of a source that is not the member must outlive the cut, or
		// the short name reads as the member.
		if uniq[i].kind != flow.SourceMember && strings.HasSuffix(uniq[i].text, doubt) && !strings.HasSuffix(short, doubt) {
			short += doubt
		}
		out[uniq[i]] = short
	}

	return out
}

// sharesPrefix reports whether a name other than the one at skip starts with p.
func sharesPrefix(names [][]rune, skip int, p []rune) bool {
	for i, n := range names {
		if i != skip && len(n) >= len(p) && string(n[:len(p)]) == string(p) {
			return true
		}
	}

	return false
}
