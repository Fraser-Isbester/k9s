// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui_test

import (
	"testing"

	"github.com/derailed/k9s/internal/ui"
	"github.com/stretchr/testify/assert"
)

func TestPlainText(t *testing.T) {
	uu := map[string]struct{ in, out string }{
		"plain":      {"hello [red] world", "hello [red] world"},
		"newlines":   {"a\nb\r\nc", "a\nb\nc"},
		"lone cr":    {"50%\r100%", "50%\n100%"},
		"tab":        {"a\tb", "a    b"},
		"sgr":        {"\x1b[31mred\x1b[0m ok", "red ok"},
		"csi cursor": {"a\x1b[2J\x1b[1;1Hb", "ab"},
		"osc title":  {"x\x1b]0;pwned\x07y", "xy"},
		"osc st":     {"x\x1b]8;;http://e\x1b\\link\x1b]8;;\x1b\\y", "xlinky"},
		"charset":    {"a\x1b(Bb", "ab"},
		"unit sep":   {"a\x1fb", "ab"},
		"c1":         {"a\u009bb", "ab"},
		"bidi":       {"a\u202eb\u2066c", "abc"},
		"bell nul":   {"a\x07\x00b\x7f", "ab"},
		"line sep":   {"a\u2028b", "a\nb"},
		"emoji zwj":  {"👩‍💻", "👩‍💻"},
		"trailing":   {"abc\x1b", "abc"},
		"unicode":    {"⎈ use1 → 3", "⎈ use1 → 3"},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.out, ui.PlainText(u.in))
		})
	}
}
