// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// matcher is a label matcher of a selector.
type matcher struct{ name, op, value string }

// Scoped tells if every vector selector of a query carries every matcher of
// a scope, as on a source that several clusters write to, where a selector
// without them reads the series of all. It errs on the side of refusing: a
// query it cannot read is not scoped.
func Scoped(q, scope string) error {
	want, err := parseMatchers(scope)
	if err != nil {
		return err
	}
	if len(want) == 0 {
		return nil
	}

	s := scopeScan{q: q, want: want, scope: strings.TrimSpace(scope)}

	return s.run()
}

type scopeScan struct {
	q     string
	i     int
	want  []matcher
	scope string
	// operand is true if the last token ended an operand: what follows a
	// word like "and" then is the operator and not a metric of that name.
	operand bool
	// cmp is true if the last token was a comparison, which "bool" may follow.
	cmp bool
	// labels is true if the last token was a list of labels, which
	// "group_left" may follow.
	labels bool
}

func (s *scopeScan) run() error {
	for s.skipSpace(); s.i < len(s.q); s.skipSpace() {
		c := s.q[s.i]
		if !isWordChar(c, true) {
			s.labels = false
		}
		switch {
		case c == '"' || c == '\'' || c == '`':
			n, err := stringLen(s.q[s.i:])
			if err != nil {
				return err
			}
			s.i += n
			s.operand, s.cmp = true, false
		case c == '[':
			n := strings.IndexByte(s.q[s.i:], ']')
			if n < 0 {
				return errors.New("unterminated range")
			}
			s.i += n + 1
			s.operand, s.cmp = true, false
		case c == '{':
			if err := s.selector(""); err != nil {
				return err
			}
		case isWordChar(c, true):
			if err := s.word(); err != nil {
				return err
			}
		case c >= '0' && c <= '9' || c == '.':
			for s.i < len(s.q) && (isWordChar(s.q[s.i], false) || s.q[s.i] == '.') {
				s.i++
			}
			s.operand, s.cmp = true, false
		default:
			s.i++
			s.operand = c == ')'
			s.cmp = c == '=' || c == '<' || c == '>'
		}
	}

	return nil
}

func (s *scopeScan) skipSpace() {
	for s.i < len(s.q) {
		switch c := s.q[s.i]; {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			s.i++
		case c == '#':
			n := strings.IndexByte(s.q[s.i:], '\n')
			if n < 0 {
				s.i = len(s.q)
				return
			}
			s.i += n
		default:
			return
		}
	}
}

// peek is the next byte that is not space, or 0.
func (s *scopeScan) peek() byte {
	s.skipSpace()
	if s.i < len(s.q) {
		return s.q[s.i]
	}

	return 0
}

// word reads a word: a function, a keyword, or the metric of a selector.
func (s *scopeScan) word() error {
	start := s.i
	for s.i < len(s.q) && (isWordChar(s.q[s.i], false) || s.q[s.i] == '.') {
		s.i++
	}
	w := s.q[start:s.i]
	lw := strings.ToLower(w)
	next := s.peek()
	wasLabels := s.labels
	s.labels = false

	switch lw {
	case "inf", "nan":
		if next != '{' {
			s.operand, s.cmp = true, false
			return nil
		}
	case "by", "without", "on", "ignoring", "group_left", "group_right":
		// A list of labels follows, none of which is a selector.
		if next == '(' {
			n := strings.IndexByte(s.q[s.i:], ')')
			if n < 0 {
				return errors.New("unterminated label list")
			}
			s.i += n + 1
			s.operand, s.cmp, s.labels = false, false, true
			return nil
		}
		if wasLabels && strings.HasPrefix(lw, "group_") && next != '{' {
			return nil
		}
	case "and", "or", "unless", "atan2", "offset":
		if s.operand && next != '{' {
			s.operand, s.cmp = false, false
			return nil
		}
	case "bool":
		if s.cmp && next != '{' {
			s.cmp = false
			return nil
		}
	}

	switch {
	case next == '(':
		// A function or an aggregation.
		s.operand, s.cmp = false, false
		return nil
	case next == '{':
		return s.selector(w)
	case s.aggregates():
		s.operand, s.cmp = false, false
		return nil
	}

	return fmt.Errorf("%s reads every cluster of the source: it must carry {%s}", w, s.scope)
}

// aggregates tells if a grouping follows, as in sum by (job) (up): the word
// before it is then an aggregation.
func (s *scopeScan) aggregates() bool {
	rest := strings.ToLower(s.q[s.i:])
	for _, kw := range []string{"by", "without"} {
		if strings.HasPrefix(rest, kw) && strings.HasPrefix(strings.TrimLeft(rest[len(kw):], " \t\n\r"), "(") {
			return true
		}
	}

	return false
}

// selector checks the matchers that open at the cursor.
func (s *scopeScan) selector(metric string) error {
	end, err := blockLen(s.q[s.i:])
	if err != nil {
		return err
	}
	block := s.q[s.i+1 : s.i+end-1]
	s.i += end
	s.operand, s.cmp = true, false

	got, err := parseMatchers(block)
	if err != nil {
		return err
	}
	for _, w := range s.want {
		found := false
		for _, g := range got {
			found = found || g == w
		}
		if !found {
			if metric == "" {
				metric = "{" + strings.TrimSpace(block) + "}"
			}

			return fmt.Errorf("%s reads every cluster of the source: it must carry {%s}", metric, s.scope)
		}
	}

	return nil
}

// blockLen is the length of the braces that start s, strings skipped.
func blockLen(s string) (int, error) {
	for i := 1; i < len(s); {
		switch s[i] {
		case '"', '\'', '`':
			n, err := stringLen(s[i:])
			if err != nil {
				return 0, err
			}
			i += n
		case '}':
			return i + 1, nil
		default:
			i++
		}
	}

	return 0, errors.New("unterminated selector")
}

// stringLen is the length of the string literal that starts s.
func stringLen(s string) (int, error) {
	q := s[0]
	for i := 1; i < len(s); i++ {
		switch {
		case s[i] == '\\' && q != '`':
			i++
		case s[i] == q:
			return i + 1, nil
		}
	}

	return 0, errors.New("unterminated string")
}

// parseMatchers reads a comma separated list of matchers. A quoted name with
// no operator, the metric of a selector, is passed over.
func parseMatchers(list string) ([]matcher, error) {
	var mm []matcher
	rest := strings.TrimSpace(list)
	for rest != "" {
		var name string
		if c := rest[0]; c == '"' || c == '\'' || c == '`' {
			n, err := stringLen(rest)
			if err != nil {
				return nil, err
			}
			v, err := unquote(rest[:n])
			if err != nil {
				return nil, err
			}
			name, rest = v, strings.TrimSpace(rest[n:])
		} else {
			i := 0
			for i < len(rest) && isLabelChar(rest[i], i == 0) {
				i++
			}
			if i == 0 {
				return nil, fmt.Errorf("invalid matchers %q: label name expected", list)
			}
			name, rest = rest[:i], strings.TrimSpace(rest[i:])
		}

		var op string
		for _, o := range []string{"=~", "!~", "!=", "="} {
			if strings.HasPrefix(rest, o) {
				op = o
				break
			}
		}
		if op != "" {
			rest = strings.TrimSpace(rest[len(op):])
			if rest == "" {
				return nil, fmt.Errorf("invalid matchers %q: value expected", list)
			}
			n, err := stringLen(rest)
			if err != nil || !strings.ContainsRune("\"'`", rune(rest[0])) {
				return nil, fmt.Errorf("invalid matchers %q: quoted value expected", list)
			}
			v, err := unquote(rest[:n])
			if err != nil {
				return nil, err
			}
			mm = append(mm, matcher{name: name, op: op, value: v})
			rest = strings.TrimSpace(rest[n:])
		}

		switch {
		case rest == "":
		case rest[0] == ',':
			rest = strings.TrimSpace(rest[1:])
		default:
			return nil, fmt.Errorf("invalid matchers %q: ',' expected", list)
		}
	}

	return mm, nil
}

// unquote reads a PromQL string literal.
func unquote(s string) (string, error) {
	if s[0] == '\'' {
		if strings.ContainsAny(s[1:len(s)-1], `\"`) {
			return "", fmt.Errorf("unsupported string %s", s)
		}
		return s[1 : len(s)-1], nil
	}

	return strconv.Unquote(s)
}

func isWordChar(c byte, first bool) bool {
	return c == ':' || isLabelChar(c, first)
}
