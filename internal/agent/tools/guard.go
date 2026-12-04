// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"context"
	"errors"
	"fmt"

	"github.com/derailed/k9s/internal/agent"
)

// Preauthorized is an approver for hosts where the person authorized changes
// ahead of time, such as the context list given to the MCP server. It approves
// everything the guard lets through: the guard, not the approver, is then what
// limits the changes.
type Preauthorized struct{}

// Approve implements agent.Approver.
func (Preauthorized) Approve(context.Context, *agent.Approval) (agent.Decision, error) {
	return agent.ApproveOnce, nil
}

// write is the guard of the tools that change a cluster. In order: changes
// are enabled, the context may be changed and is not read-only, the budget is
// not spent, the server accepts the change in a dry run, the user approves it.
// Only then it runs. Whatever stops the call is audited.
func (r *Registry) write(t *tool, cc *callCtx, rec *Record) agent.ToolResult {
	ctx, name := cc.ctx, cc.sess.Context()
	if !r.o.Writes {
		return r.refuse(ctx, rec, fmt.Sprintf("changes are disabled in this session, so %q cannot be changed", name))
	}
	if err := r.writable(name); err != nil {
		return r.refuse(ctx, rec, err.Error())
	}
	if r.o.ReadOnly(name) {
		return r.refuse(ctx, rec, readOnlyErr(name).Error()+": nothing was changed")
	}
	if t.needsExec && !r.o.AllowExec {
		return r.refuse(ctx, rec, "exec is disabled in this session")
	}
	if r.spent() {
		return r.refuse(ctx, rec, fmt.Sprintf("the budget of %d changes for this session is spent: nothing was changed", r.o.MaxWrites))
	}

	pctx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	cc.ctx = pctx
	p, err := t.plan(cc)
	cancel()
	cc.ctx = ctx
	if err != nil {
		if ctx.Err() != nil {
			return r.canceled(rec)
		}

		return r.refuse(ctx, rec, scrubText(fmt.Sprintf("cluster %q: nothing was changed: %v", name, err)))
	}
	if p.noop != "" {
		agent.Report(ctx, agent.ToolDone, "no change")
		rec.Outcome = OutcomeOK

		return r.result(p.noop)
	}

	if res, ok := r.approve(ctx, t, p, rec, name); !ok {
		return res
	}
	if !r.spend() {
		return r.refuse(ctx, rec, fmt.Sprintf("the budget of %d changes for this session is spent: nothing was changed", r.o.MaxWrites))
	}

	agent.Report(ctx, agent.ToolRunning, "")
	timeout := p.timeout
	if timeout == 0 {
		timeout = DefaultTimeout
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	text, err := p.run(rctx)
	if err != nil {
		if ctx.Err() != nil {
			return r.canceled(rec)
		}

		return errResult(scrubText(fmt.Sprintf("cluster %q: %v", name, err)))
	}
	agent.Report(ctx, agent.ToolDone, firstLine(text))
	rec.Outcome = OutcomeOK

	return r.result(text)
}

// approve asks the user, unless the context is trusted and the change allows
// it. It returns false with the result to give if the change must not run.
func (r *Registry) approve(ctx context.Context, t *tool, p *plan, rec *Record, name string) (agent.ToolResult, bool) {
	if r.isAuto(name) && !p.noTrust {
		rec.Decision = DecisionAuto

		return agent.ToolResult{}, true
	}
	if r.o.Approver == nil {
		return r.refuse(ctx, rec, "nobody is available to approve changes: nothing was changed"), false
	}
	// A detail that had to be cut was not seen whole: approve this change only.
	detail := cutDetail(p.detail)
	canTrust := !p.noTrust && detail == p.detail
	d, err := r.ask1(ctx, &agent.Approval{
		Tool:     t.name,
		Action:   agent.Action{Verb: rec.Verb, Object: rec.Object, Cluster: name, Mutating: true},
		Summary:  p.summary,
		Detail:   detail,
		CanTrust: canTrust,
	})
	switch {
	case err != nil:
		if ctx.Err() != nil || errors.Is(err, context.Canceled) {
			return r.canceled(rec), false
		}

		return r.refuse(ctx, rec, "the approval failed: "+err.Error()+": nothing was changed"), false
	case d == agent.Deny:
		rec.Decision, rec.Outcome, rec.Reason = DecisionDenied, OutcomeDenied, "denied by the user"
		agent.Report(ctx, agent.ToolDenied, "denied by the user")

		return errResult("the user denied this change. Nothing was changed."), false
	case d == agent.ApproveContext && canTrust:
		r.mx.Lock()
		r.auto[name] = true
		r.mx.Unlock()
		if r.o.OnTrust != nil {
			r.o.OnTrust()
		}
	}
	rec.Decision = DecisionApproved

	return agent.ToolResult{}, true
}

func (*Registry) canceled(rec *Record) agent.ToolResult {
	rec.Outcome = OutcomeCanceled

	return errResult("canceled")
}

// spent tells if the budget of changes is used up.
func (r *Registry) spent() bool {
	r.mx.Lock()
	defer r.mx.Unlock()

	return r.o.MaxWrites > 0 && r.writes >= r.o.MaxWrites
}

// spend takes one change off the budget.
func (r *Registry) spend() bool {
	r.mx.Lock()
	defer r.mx.Unlock()
	if r.o.MaxWrites > 0 && r.writes >= r.o.MaxWrites {
		return false
	}
	r.writes++

	return true
}

// ask1 puts a question to the user. Questions are asked one at a time.
func (r *Registry) ask1(ctx context.Context, a *agent.Approval) (agent.Decision, error) {
	select {
	case r.ask <- struct{}{}:
	case <-ctx.Done():
		return agent.Deny, ctx.Err()
	}
	defer func() { <-r.ask }()

	agent.Report(ctx, agent.ToolAwaitingApproval, "")

	return r.o.Approver.Approve(ctx, a)
}
