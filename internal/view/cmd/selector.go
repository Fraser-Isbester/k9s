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
)

const (
	allContexts = "*"
	fleetPrefix = "fleet:"
	istioMesh   = "istio"
)

// ContextSelector is what a context argument asks for.
type ContextSelector struct {
	Kind SelectorKind
	// Contexts lists the contexts of SelectOne and SelectList, de-duplicated,
	// in the order given.
	Contexts []string
	// Fleet is the name of a SelectFleet selector.
	Fleet string
}

// ParseContextSelector parses the value of a context argument: `ctx`,
// `a,b,c`, `*` or `fleet:name`. Blanks around names and commas, double quotes
// and trailing commas are ignored.
func ParseContextSelector(s string) (ContextSelector, error) {
	s = unquote(s)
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

	var ctxs []string
	for p := range strings.SplitSeq(s, ",") {
		p = unquote(p)
		switch {
		case p == "":
		case p == allContexts || strings.HasPrefix(p, fleetPrefix):
			return ContextSelector{}, fmt.Errorf("%q can't be combined with other contexts", p)
		case !slices.Contains(ctxs, p):
			ctxs = append(ctxs, p)
		}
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
