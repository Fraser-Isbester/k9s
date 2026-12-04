// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestScrubText(t *testing.T) {
	for name, tc := range map[string]struct{ in, want string }{
		"plain text":  {"pod web-1 is ready", "pod web-1 is ready"},
		"key in log":  {"using client-key-data: QUJD and more", "using client-key-data: <redacted> and more"},
		"json key":    {`{"client-key-data": "QUJD"}`, `{"client-key-data": <redacted>}`},
		"token field": {"    token: abcdefghijklmnopqrstuvwxyz0123", "    token: <redacted>"},
		"short token": {"token: abc", "token: abc"},
		"private key": {"x\n-----BEGIN RSA PRIVATE KEY-----\nMIIB\n-----END RSA PRIVATE KEY-----\ny", "x\n<redacted: private key>\ny"},
		"cut key":     {"-----BEGIN PRIVATE KEY-----\nMIIB", "<redacted: private key>"},
	} {
		assert.Equal(t, tc.want, scrubText(tc.in), name)
	}
}

func TestCapText(t *testing.T) {
	text, cut := capText("short", 100)
	assert.False(t, cut)
	assert.Equal(t, "short", text)

	text, cut = capText("line one\nline two\nline three", 20)
	assert.True(t, cut)
	assert.Contains(t, text, "line one\nline two\n[truncated: showing 17 of 28 bytes")

	text, cut = capText("héllo wörld", 2)
	assert.True(t, cut)
	assert.Contains(t, text, "[truncated")
}

func TestShellLine(t *testing.T) {
	assert.Equal(t, `ls -l 'a b' '' 'it'\''s'`, shellLine([]string{"ls", "-l", "a b", "", "it's"}))
}
