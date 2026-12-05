// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// labelPod is the label that names a pod.
const labelPod = "pod"

// Quote returns v as a PromQL string literal.
func Quote(v string) string {
	return strconv.Quote(v)
}

// ValidMatchers reports whether s is a comma separated list of label matchers
// (name op "value"); it guards against breaking out of a selector.
func ValidMatchers(s string) error {
	rest := strings.TrimSpace(s)
	for rest != "" {
		i := 0
		for i < len(rest) && isLabelChar(rest[i], i == 0) {
			i++
		}
		if i == 0 {
			return fmt.Errorf("invalid matchers %q: label name expected", s)
		}
		rest = strings.TrimLeft(rest[i:], " ")

		var op string
		for _, o := range []string{"=~", "!~", "!=", "="} {
			if strings.HasPrefix(rest, o) {
				op = o
				break
			}
		}
		if op == "" {
			return fmt.Errorf("invalid matchers %q: operator expected", s)
		}
		rest = strings.TrimLeft(rest[len(op):], " ")

		n, err := quotedLen(rest)
		if err != nil {
			return fmt.Errorf("invalid matchers %q: %w", s, err)
		}
		rest = strings.TrimLeft(rest[n:], " ")
		if rest == "" {
			break
		}
		if rest[0] != ',' {
			return fmt.Errorf("invalid matchers %q: ',' expected", s)
		}
		rest = strings.TrimLeft(rest[1:], " ")
	}

	return nil
}

func isLabelChar(c byte, first bool) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (!first && c >= '0' && c <= '9')
}

// quotedLen returns the length of the double quoted string starting s.
func quotedLen(s string) (int, error) {
	if s == "" || s[0] != '"' {
		return 0, errors.New("quoted value expected")
	}
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
		case '"':
			return i + 1, nil
		}
	}

	return 0, errors.New("unterminated string")
}

// duration formats d as a PromQL duration.
func duration(d time.Duration) string {
	switch {
	case d <= 0:
		return "0s"
	case d%time.Hour == 0:
		return strconv.FormatInt(int64(d/time.Hour), 10) + "h"
	case d%time.Minute == 0:
		return strconv.FormatInt(int64(d/time.Minute), 10) + "m"
	case d%time.Second == 0:
		return strconv.FormatInt(int64(d/time.Second), 10) + "s"
	default:
		return strconv.FormatInt(d.Milliseconds(), 10) + "ms"
	}
}

// moreMatchers renders extra matchers as a comma led list, to append to a selector.
func moreMatchers(m string) string {
	if m = strings.TrimSpace(m); m == "" {
		return ""
	}

	return "," + m
}

// selector renders extra matchers as a selector of their own, or nothing.
func selector(m string) string {
	if m = strings.TrimSpace(m); m == "" {
		return ""
	}

	return "{" + m + "}"
}
