// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"strings"

	"github.com/mattn/go-runewidth"
	"github.com/rivo/uniseg"
)

// cond measures the cells a cluster takes. It is not told the locale: the glyphs
// of the renderer (bars, arrows, dots) are one cell wide whatever it is, and
// the same snapshot paints the same screen everywhere.
var cond = &runewidth.Condition{StrictEmojiNeutral: true}

// A name is measured, cut and painted by the same unit: the grapheme cluster,
// one character as it reads, however many runes it takes. A cluster takes the
// cells width says, and is never split.

// clusters splits s into grapheme clusters.
func clusters(s string) []string {
	var out []string
	for g := uniseg.NewGraphemes(s); g.Next(); {
		out = append(out, g.Str())
	}

	return out
}

// clusterWidth is the width of a cluster in cells: 0 for one that shows
// nothing, 2 for a CJK character or an emoji, and at most that.
func clusterWidth(g string) int { return min(cond.StringWidth(g), 2) }

// width is the width of s in cells.
func width(s string) int {
	var w int
	for _, g := range clusters(s) {
		w += clusterWidth(g)
	}

	return w
}

// cut shortens s to w cells with an ellipsis.
func cut(s string, w int) string {
	switch {
	case w <= 0:
		return ""
	case width(s) <= w:
		return s
	case w == 1:
		return "…"
	}

	return head(s, w-1) + "…"
}

// head is the longest start of s that fits in w cells.
func head(s string, w int) string {
	var (
		b    strings.Builder
		used int
	)
	for _, g := range clusters(s) {
		c := clusterWidth(g)
		if used+c > w {
			break
		}
		used += c
		b.WriteString(g)
	}

	return b.String()
}

// tail is the longest end of s that fits in w cells.
func tail(s string, w int) string {
	gg := clusters(s)
	used, from := 0, len(gg)
	for i := len(gg) - 1; i >= 0; i-- {
		c := clusterWidth(gg[i])
		if used+c > w {
			break
		}
		used += c
		from = i
	}

	return strings.Join(gg[from:], "")
}

// middle shortens s to w cells keeping its head and tail, like pod names
// whose suffix tells them apart.
func middle(s string, w int) string {
	if width(s) <= w || w < 5 {
		return cut(s, w)
	}
	t := (w - 1) / 2

	return head(s, w-1-t) + "~" + tail(s, t)
}
