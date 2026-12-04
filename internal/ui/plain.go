// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui

import "strings"

// PlainText returns s without what a terminal would act on: escape sequences
// and control characters, and the characters that reorder or hide text.
// Newlines are kept, tabs become spaces, a lone carriage return is a newline.
func PlainText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	rr := []rune(s)
	for i := 0; i < len(rr); i++ {
		r := rr[i]
		switch {
		case r == 0x1b:
			i = skipEscape(rr, i)
		case r == '\n':
			b.WriteByte('\n')
		case r == '\r':
			if i+1 >= len(rr) || rr[i+1] != '\n' {
				b.WriteByte('\n')
			}
		case r == '\t':
			b.WriteString("    ")
		case r < 0x20, r == 0x7f, r >= 0x80 && r <= 0x9f, hidden(r):
		case r == 0x2028 || r == 0x2029:
			b.WriteByte('\n')
		default:
			b.WriteRune(r)
		}
	}

	return b.String()
}

func hidden(r rune) bool {
	switch {
	case r >= 0x200b && r <= 0x200c, r == 0x200e, r == 0x200f:
		return true
	case r >= 0x202a && r <= 0x202e, r >= 0x2066 && r <= 0x2069:
		return true
	}

	return r == 0xfeff
}

// skipEscape returns the index of the last rune of the escape sequence that
// starts at rr[i].
func skipEscape(rr []rune, i int) int {
	if i+1 >= len(rr) {
		return i
	}
	switch rr[i+1] {
	case '[':
		for j := i + 2; j < len(rr); j++ {
			if rr[j] >= 0x40 && rr[j] <= 0x7e {
				return j
			}
		}
	case ']', 'P', '_', '^', 'X':
		for j := i + 2; j < len(rr); j++ {
			if rr[j] == 0x07 {
				return j
			}
			if rr[j] == 0x1b && j+1 < len(rr) && rr[j+1] == '\\' {
				return j + 1
			}
		}
	default:
		j := i + 1
		for j < len(rr) && rr[j] >= 0x20 && rr[j] <= 0x2f {
			j++
		}
		if j < len(rr) {
			return j
		}
	}

	return len(rr) - 1
}
