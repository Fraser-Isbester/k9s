// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"github.com/derailed/k9s/internal/agent"
)

// Confirmation policies of an external server.
const (
	ConfirmAlways = "always"
	ConfirmWrites = "writes"
)

// Guard wraps the tool set of an external server, whose tools are listed as
// server_tool. A call asks the user first: always, or only for the tools that
// do not say they only read. Its result is scrubbed of credentials, capped and
// audited like those of the fleet tools. Nobody can trust an external tool
// for the session: each call asks again.
func (r *Registry) Guard(server, confirm string, set agent.ToolSet) agent.ToolSet {
	return &guarded{r: r, server: server, confirm: confirm, set: set}
}

type guarded struct {
	r       *Registry
	server  string
	confirm string
	set     agent.ToolSet
}

// Specs implements agent.ToolSet.
func (g *guarded) Specs() []agent.ToolSpec { return g.set.Specs() }

// Describe implements agent.ToolSet.
func (g *guarded) Describe(c agent.ToolCall) agent.Action {
	act := g.set.Describe(c)
	act.Object = g.server
	act.Mutating = act.Mutating || g.mutating(c.Name)

	return act
}

func (g *guarded) mutating(name string) bool {
	for _, sp := range g.set.Specs() {
		if sp.Name == name {
			return sp.Mutating
		}
	}

	return true
}

// Call implements agent.ToolSet.
func (g *guarded) Call(ctx context.Context, c agent.ToolCall) (res agent.ToolResult) {
	r := g.r
	start := r.o.Now()
	mutating := g.mutating(c.Name)
	rec := &Record{
		At: start, Source: r.sourceName(), Session: r.session, Tool: g.server + "_" + c.Name, Verb: c.Name, Object: g.server,
		Mutating: mutating, Decision: DecisionNA, ArgsDigest: digest(c.Args),
	}
	defer func() {
		if p := recover(); p != nil {
			res = agent.ToolResult{Text: fmt.Sprintf("internal error in %s: %v", c.Name, p), IsError: true}
		}
		res.CallID = c.ID
		r.finish(rec, &res, start)
	}()

	if g.confirm == ConfirmAlways || mutating {
		if out, ok := g.approve(ctx, c, rec, mutating); !ok {
			return out
		}
	}

	agent.Report(ctx, agent.ToolRunning, "")
	res = g.set.Call(ctx, c)
	if ctx.Err() != nil {
		rec.Outcome = OutcomeCanceled

		return errResult("canceled")
	}
	failed := res.IsError
	res = r.result(res.Text)
	res.IsError = failed
	if failed {
		rec.Outcome = OutcomeError
	} else {
		rec.Outcome = OutcomeOK
		agent.Report(ctx, agent.ToolDone, "")
	}

	return res
}

// approve asks the user to let the call run.
func (g *guarded) approve(ctx context.Context, c agent.ToolCall, rec *Record, mutating bool) (agent.ToolResult, bool) {
	r := g.r
	if r.o.Approver == nil {
		return r.refuse(ctx, rec, fmt.Sprintf("nobody is available to approve the use of %s: it was not run", rec.Tool)), false
	}
	d, err := r.ask1(ctx, &agent.Approval{
		Tool:    rec.Tool,
		Action:  agent.Action{Verb: c.Name, Object: g.server, Mutating: mutating},
		Summary: fmt.Sprintf("run %s of the server %s", c.Name, g.server),
		Detail:  cutDetail(argsText(c.Args)),
	})
	switch {
	case err != nil:
		if ctx.Err() != nil {
			return r.canceled(rec), false
		}

		return r.refuse(ctx, rec, "the approval failed: "+err.Error()), false
	case d == agent.Deny:
		rec.Decision, rec.Outcome, rec.Reason = DecisionDenied, OutcomeDenied, "denied by the user"
		agent.Report(ctx, agent.ToolDenied, "denied by the user")

		return errResult("the user denied this call. Nothing was run."), false
	}
	rec.Decision = DecisionApproved

	return agent.ToolResult{}, true
}

// argsText shows the arguments of a call as the user should check them.
func argsText(raw json.RawMessage) string {
	var out bytes.Buffer
	if json.Indent(&out, raw, "", "  ") != nil {
		return scrubText(string(raw))
	}

	return scrubText(out.String())
}
