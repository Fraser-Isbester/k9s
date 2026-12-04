// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package provider

import (
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSSEReader(t *testing.T) {
	uu := map[string]struct {
		in   string
		want []sseEvent
	}{
		"named and unnamed": {
			in:   "event: a\ndata: 1\n\ndata: 2\n\n",
			want: []sseEvent{{Name: "a", Data: "1"}, {Data: "2"}},
		},
		"multi line data joins with newline": {
			in:   "data: l1\ndata: l2\n\n",
			want: []sseEvent{{Data: "l1\nl2"}},
		},
		"comments, retry and id are ignored": {
			in:   ": hello\nretry: 5000\nid: 7\ndata: x\n\n",
			want: []sseEvent{{Data: "x"}},
		},
		"crlf": {
			in:   "event: e\r\ndata: x\r\n\r\n",
			want: []sseEvent{{Name: "e", Data: "x"}},
		},
		"no space after colon": {
			in:   "data:x\n\n",
			want: []sseEvent{{Data: "x"}},
		},
		"extra blank lines": {
			in:   "\n\n\ndata: x\n\n\n\n",
			want: []sseEvent{{Data: "x"}},
		},
		"last event without blank line": {
			in:   "data: x",
			want: []sseEvent{{Data: "x"}},
		},
		"event name alone is not dispatched at eof": {
			in:   "event: lonely\n",
			want: nil,
		},
	}
	for name, u := range uu {
		t.Run(name, func(t *testing.T) {
			r := newSSEReader(strings.NewReader(u.in))
			var got []sseEvent
			for {
				ev, err := r.Next()
				if err == io.EOF { //nolint:errorlint // the reader returns the sentinel itself.
					break
				}
				require.NoError(t, err)
				got = append(got, ev)
			}
			assert.Equal(t, u.want, got)
		})
	}
}

func TestSSELargeLine(t *testing.T) {
	big := strings.Repeat("x", 3<<20)
	r := newSSEReader(strings.NewReader("data: " + big + "\n\n"))
	ev, err := r.Next()
	require.NoError(t, err)
	assert.Len(t, ev.Data, len(big))
}

func TestSSELineTooLong(t *testing.T) {
	r := newSSEReader(strings.NewReader("data: " + strings.Repeat("x", maxSSELine+10) + "\n\n"))
	_, err := r.Next()
	require.Error(t, err)
	assert.NotErrorIs(t, err, io.EOF)
}
