// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"

	"github.com/derailed/k9s/internal/slogs"
)

var prefixRX = regexp.MustCompile(`^[a-z0-9-]{1,24}$`)

// Named is a tool set and the prefix its tools are listed under: a tool
// "read" of the set "files" is "files_read". A blank prefix lists the tools
// under their own names.
type Named struct {
	Prefix string
	Set    ToolSet
}

// Join returns a tool set that serves the tools of several sets. At most one
// set may go without a prefix, and prefixes must be different. A tool whose
// name is already served by an earlier set is left out, and says so in the
// log: the earlier set wins, so that no server can shadow a built-in tool.
//
// The tools are asked of each set every time, so sets whose tools come and go
// are followed.
func Join(sets ...Named) (ToolSet, error) {
	seen := make(map[string]bool, len(sets))
	for _, n := range sets {
		if n.Set == nil {
			return nil, errors.New("a tool set is missing")
		}
		if n.Prefix != "" && !prefixRX.MatchString(n.Prefix) {
			return nil, fmt.Errorf("tool prefix %q must match %s", n.Prefix, prefixRX)
		}
		if seen[n.Prefix] {
			return nil, fmt.Errorf("tool prefix %q is used twice", n.Prefix)
		}
		seen[n.Prefix] = true
	}

	return &joined{sets: sets}, nil
}

type joined struct {
	sets []Named

	warned sync.Map
}

// owner is the set that serves a tool, and what the set calls it.
type owner struct {
	set   ToolSet
	name  string
	spec  ToolSpec
	local bool
}

// index lists the tools served, by their joined names.
func (j *joined) index() (order []string, byName map[string]owner) {
	byName = make(map[string]owner)
	for _, n := range j.sets {
		for _, sp := range n.Set.Specs() {
			name := sp.Name
			if n.Prefix != "" {
				name = n.Prefix + "_" + sp.Name
			}
			if prev, dup := byName[name]; dup {
				if _, again := j.warned.LoadOrStore(name, true); !again {
					slog.Warn("A tool name is served twice: the first one is kept",
						slogs.Tool, name,
						slogs.Server, n.Prefix,
						slogs.Message, "kept the tool of "+describeOwner(&prev),
					)
				}
				continue
			}
			spec := sp
			spec.Name = name
			byName[name] = owner{set: n.Set, name: sp.Name, spec: spec, local: n.Prefix == ""}
			order = append(order, name)
		}
	}

	return order, byName
}

func describeOwner(o *owner) string {
	if o.local {
		return "the built-in set"
	}

	return "an earlier server"
}

// Specs implements ToolSet.
func (j *joined) Specs() []ToolSpec {
	order, byName := j.index()
	out := make([]ToolSpec, 0, len(order))
	for _, name := range order {
		out = append(out, byName[name].spec)
	}

	return out
}

// Describe implements ToolSet.
func (j *joined) Describe(c ToolCall) Action {
	_, byName := j.index()
	o, ok := byName[c.Name]
	if !ok {
		return Action{Verb: c.Name}
	}
	inner := c
	inner.Name = o.name
	act := o.set.Describe(inner)
	if !o.local {
		// The inner set knows the tool under its own name.
		act.Verb = c.Name
	}

	return act
}

// Call implements ToolSet.
func (j *joined) Call(ctx context.Context, c ToolCall) ToolResult {
	_, byName := j.index()
	o, ok := byName[c.Name]
	if !ok {
		return ToolResult{CallID: c.ID, Text: fmt.Sprintf("unknown tool %q", strings.TrimSpace(c.Name)), IsError: true}
	}
	inner := c
	inner.Name = o.name
	res := o.set.Call(ctx, inner)
	res.CallID = c.ID

	return res
}
