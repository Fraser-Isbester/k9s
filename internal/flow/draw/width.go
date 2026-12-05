// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"strings"

	"github.com/mattn/go-runewidth"
)

// cond measures the cells a rune takes. It is not told the locale: the glyphs
// of the renderer (bars, arrows, dots) are one cell wide whatever it is, and
// the same snapshot paints the same screen everywhere.
var cond = &runewidth.Condition{StrictEmojiNeutral: true}

// cells is the width of a rune in cells: 0 for a combining mark, 2 for a CJK
// character or an emoji.
func cells(r rune) int { return cond.RuneWidth(r) }

// width is the width of s in cells.
func width(s string) int { return cond.StringWidth(s) }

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
	for _, r := range s {
		c := cells(r)
		if used+c > w {
			break
		}
		used += c
		b.WriteRune(r)
	}

	return b.String()
}

// tail is the longest end of s that fits in w cells.
func tail(s string, w int) string {
	rr := []rune(s)
	used, from := 0, len(rr)
	for i := len(rr) - 1; i >= 0; i-- {
		c := cells(rr[i])
		if used+c > w {
			break
		}
		used += c
		from = i
	}

	return string(rr[from:])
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
