// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package cmd

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// SelectorKind tells which form of context selector was given.
type SelectorKind int

const (
	// SelectOne is a single context: `@ctx`.
	SelectOne SelectorKind = iota
	// SelectList is an ad-hoc fleet: `@a,b,c`.
	SelectList
	// SelectAll is every context of the kubeconfig: `@*`.
	SelectAll
	// SelectFleet is a named fleet: `@fleet:name`.
	SelectFleet
	// SelectIstio is the clusters of the Istio mesh of the primary: `@istio`.
	SelectIstio
	// SelectAdjust adds and removes members of the current fleet: `@+a,-b`.
	SelectAdjust
	// SelectPrimary makes a member the primary: `@^a`.
	SelectPrimary
)

const (
	allContexts = "*"
	fleetPrefix = "fleet:"
	istioMesh   = "istio"
)

// ContextSelector is what a context argument asks for.
type ContextSelector struct {
	Kind SelectorKind
	// Contexts lists the contexts of SelectOne, SelectList and SelectPrimary,
	// and the ones SelectAdjust adds, de-duplicated, in the order given.
	Contexts []string
	// Fleet is the name of a SelectFleet selector.
	Fleet string
	// Remove lists the contexts a SelectAdjust selector removes.
	Remove []string
}

// ParseContextSelector parses the value of a context argument: `ctx`,
// `a,b,c`, `*`, `fleet:name`, `+a,-b` or `^a`. Blanks around names and commas,
// double quotes and trailing commas are ignored. A name that is quoted is a
// plain context name, even if it starts with `+`, `-` or `^`.
func ParseContextSelector(s string) (ContextSelector, error) {
	raw := strings.TrimSpace(s)
	s = unquote(raw)
	switch {
	case s == "":
		return ContextSelector{}, errors.New("no context given")
	case s == allContexts:
		return ContextSelector{Kind: SelectAll}, nil
	case s == istioMesh:
		return ContextSelector{Kind: SelectIstio}, nil
	case strings.HasPrefix(s, fleetPrefix):
		name := unquote(strings.TrimPrefix(s, fleetPrefix))
		if name == "" || strings.Contains(name, ",") {
			return ContextSelector{}, fmt.Errorf("invalid fleet selector %q, expecting fleet:<name>", s)
		}
		return ContextSelector{Kind: SelectFleet, Fleet: name}, nil
	}

	var (
		ctxs, add, remove, primary []string
		plain                      bool
	)
	wrapped := isWrapped(raw)
	for p := range strings.SplitSeq(raw, ",") {
		p = strings.TrimSpace(p)
		quoted := wrapped || strings.HasPrefix(p, `"`)
		sign := byte(0)
		if !quoted && p != "" && strings.IndexByte("+-^", p[0]) >= 0 {
			sign, p = p[0], p[1:]
		}
		p = unquote(p)
		switch {
		case p == "" && sign != 0:
			return ContextSelector{}, fmt.Errorf("no context given after %q", string(sign))
		case p == "":
			continue
		case p == allContexts || strings.HasPrefix(p, fleetPrefix):
			return ContextSelector{}, fmt.Errorf("%q can't be combined with other contexts", p)
		}
		switch sign {
		case '+':
			add = appendOnce(add, p)
		case '-':
			remove = appendOnce(remove, p)
		case '^':
			primary = appendOnce(primary, p)
		default:
			plain = true
			ctxs = appendOnce(ctxs, p)
		}
	}

	signed := len(add)+len(remove)+len(primary) > 0
	switch {
	case signed && plain:
		return ContextSelector{}, fmt.Errorf("can't mix signed and plain context names in %q. Quote a name that starts with a sign", raw)
	case len(primary) > 0 && (len(primary) > 1 || len(add)+len(remove) > 0):
		return ContextSelector{}, fmt.Errorf("^ takes a single context and can't be combined with + or - in %q", raw)
	case len(primary) == 1:
		return ContextSelector{Kind: SelectPrimary, Contexts: primary}, nil
	case signed:
		for _, n := range add {
			if slices.Contains(remove, n) {
				return ContextSelector{}, fmt.Errorf("context %q is both added and removed", n)
			}
		}
		return ContextSelector{Kind: SelectAdjust, Contexts: add, Remove: remove}, nil
	}
	switch len(ctxs) {
	case 0:
		return ContextSelector{}, errors.New("no context given")
	case 1:
		return ContextSelector{Kind: SelectOne, Contexts: ctxs}, nil
	default:
		return ContextSelector{Kind: SelectList, Contexts: ctxs}, nil
	}
}

func appendOnce(ss []string, s string) []string {
	if slices.Contains(ss, s) {
		return ss
	}

	return append(ss, s)
}

// isWrapped returns true if the whole of s is a single double quoted string.
func isWrapped(s string) bool {
	return len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' && !strings.Contains(s[1:len(s)-1], `"`)
}

func unquote(s string) string {
	return strings.TrimSpace(strings.Trim(strings.TrimSpace(s), `"`))
}

// ContextSelector returns the parsed context argument, if any. A malformed
// argument is reported as an error.
func (c *Interpreter) ContextSelector() (sel ContextSelector, ok bool, err error) {
	raw, ok := c.HasContext()
	if !ok {
		return ContextSelector{}, false, nil
	}
	sel, err = ParseContextSelector(raw)

	return sel, true, err
}

// joinContextList glues back a list of contexts that was split on blanks
// around its commas, as in `@a, b` or `ctx a ,b`.
func joinContextList(ff []string, bare bool) []string {
	out := make([]string, 0, len(ff))
	ctxIdx := -1
	for _, f := range ff {
		if ctxIdx >= 0 && ctxIdx == len(out)-1 && (strings.HasSuffix(out[ctxIdx], ",") || strings.HasPrefix(f, ",")) {
			out[ctxIdx] += f
			continue
		}
		if strings.HasPrefix(f, contextFlag) || (bare && len(out) == 0) {
			ctxIdx = len(out)
		}
		out = append(out, f)
	}

	return out
}
