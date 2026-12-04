// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package provider

import (
	"bufio"
	"io"
	"strings"
)

// maxSSELine bounds one line: large manifests come through as tool arguments.
const maxSSELine = 4 << 20

// sseEvent is a dispatched server-sent event.
type sseEvent struct {
	Name string
	Data string
}

// sseReader reads server-sent events: event and data fields, comment lines
// starting with a colon, a blank line to dispatch. Other fields are ignored.
type sseReader struct {
	sc *bufio.Scanner
}

func newSSEReader(r io.Reader) *sseReader {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), maxSSELine)

	return &sseReader{sc: sc}
}

// Next returns the next event, or io.EOF once the stream ended with nothing pending.
func (s *sseReader) Next() (sseEvent, error) {
	var (
		ev   sseEvent
		data []string
		seen bool
	)
	for s.sc.Scan() {
		line := s.sc.Text()
		if line == "" {
			if seen {
				ev.Data = strings.Join(data, "\n")
				return ev, nil
			}
			continue
		}
		if line[0] == ':' {
			continue
		}
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "event":
			ev.Name, seen = value, true
		case "data":
			data, seen = append(data, value), true
		}
	}
	if err := s.sc.Err(); err != nil {
		return sseEvent{}, err
	}
	if seen && len(data) > 0 {
		ev.Data = strings.Join(data, "\n")
		return ev, nil
	}

	return sseEvent{}, io.EOF
}
