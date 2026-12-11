// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package agenttest

import (
	"context"
	"slices"
	"sync"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleet"
)

var (
	_ agent.ToolSet    = (*ToolSet)(nil)
	_ agent.Approver   = ApproverFunc(nil)
	_ agent.ViewSource = ViewFunc(nil)
	_ agent.Fleet      = (*Fleet)(nil)
)

// ToolSet is a fake agent.ToolSet.
type ToolSet struct {
	// Tools are what Specs returns.
	Tools []agent.ToolSpec
	// Fn runs a call. Without it, every call succeeds with the text "ok".
	Fn func(ctx context.Context, c agent.ToolCall) agent.ToolResult
	// Describer summarizes a call. Without it, the verb is the tool name.
	Describer func(c agent.ToolCall) agent.Action

	mx    sync.Mutex
	calls []agent.ToolCall
}

// Specs implements agent.ToolSet.
func (t *ToolSet) Specs() []agent.ToolSpec { return slices.Clone(t.Tools) }

// Describe implements agent.ToolSet.
func (t *ToolSet) Describe(c agent.ToolCall) agent.Action {
	if t.Describer != nil {
		return t.Describer(c)
	}

	return agent.Action{Verb: c.Name}
}

// Call implements agent.ToolSet.
func (t *ToolSet) Call(ctx context.Context, c agent.ToolCall) agent.ToolResult {
	t.mx.Lock()
	t.calls = append(t.calls, c)
	t.mx.Unlock()

	if t.Fn == nil {
		return agent.ToolResult{CallID: c.ID, Text: "ok"}
	}
	r := t.Fn(ctx, c)
	r.CallID = c.ID

	return r
}

// Calls returns the calls received so far.
func (t *ToolSet) Calls() []agent.ToolCall {
	t.mx.Lock()
	defer t.mx.Unlock()

	return slices.Clone(t.calls)
}

// ApproverFunc is a fake agent.Approver.
type ApproverFunc func(ctx context.Context, a *agent.Approval) (agent.Decision, error)

// Approve implements agent.Approver.
func (f ApproverFunc) Approve(ctx context.Context, a *agent.Approval) (agent.Decision, error) {
	return f(ctx, a)
}

// Always returns an approver that answers d to every request.
func Always(d agent.Decision) ApproverFunc {
	return func(context.Context, *agent.Approval) (agent.Decision, error) { return d, nil }
}

// Gate is an approver that waits for the test to answer: each request is
// handed out on Requests, and the answer is read from the returned channel.
type Gate struct {
	requests chan GateRequest
}

// GateRequest is a pending approval.
type GateRequest struct {
	Approval *agent.Approval
	Answer   chan<- agent.Decision
}

// NewGate returns a gate that can hold n requests at a time.
func NewGate(n int) *Gate { return &Gate{requests: make(chan GateRequest, n)} }

// Requests delivers the approvals as they are asked.
func (g *Gate) Requests() <-chan GateRequest { return g.requests }

// Approve implements agent.Approver. It returns ctx's error if ctx ends first.
func (g *Gate) Approve(ctx context.Context, a *agent.Approval) (agent.Decision, error) {
	ans := make(chan agent.Decision, 1)
	select {
	case g.requests <- GateRequest{Approval: a, Answer: ans}:
	case <-ctx.Done():
		return agent.Deny, ctx.Err()
	}
	select {
	case d := <-ans:
		return d, nil
	case <-ctx.Done():
		return agent.Deny, ctx.Err()
	}
}

// ViewFunc is a fake agent.ViewSource.
type ViewFunc func(ctx context.Context) (agent.ViewSnapshot, error)

// Snapshot implements agent.ViewSource.
func (f ViewFunc) Snapshot(ctx context.Context) (agent.ViewSnapshot, error) { return f(ctx) }

// Fleet is an agent.Fleet of sessions that look connected, or failed, but have
// no cluster behind them: only their names and health are real. Do not call
// methods of their connection.
type Fleet struct {
	*fleet.Fleet
	current fleet.ClusterName
}

// Current returns the session of the first context, which is the current one.
func (f *Fleet) Current() *fleet.Session {
	s, _ := f.Get(f.current)

	return s
}

// FleetOption tunes NewFleet.
type FleetOption func(*fleetConn)

// Unreachable makes the sessions of the named contexts Failed.
func Unreachable(contexts ...string) FleetOption {
	return func(c *fleetConn) {
		if slices.Contains(contexts, c.ctx) {
			c.down = true
		}
	}
}

// NewFleet returns a fleet with one session per context. The first one is the current context.
func NewFleet(contexts ...string) *Fleet {
	return NewFleetWith(contexts)
}

// NewFleetWith is NewFleet with options.
func NewFleetWith(contexts []string, oo ...FleetOption) *Fleet {
	f := fleet.New(nil, fleet.Options{})
	for _, name := range contexts {
		c := &fleetConn{ctx: name}
		for _, o := range oo {
			o(c)
		}
		if _, err := f.Adopt(c, nil); err != nil {
			panic("agenttest: " + err.Error())
		}
	}
	cur := fleet.ClusterName("")
	if len(contexts) > 0 {
		cur = fleet.ClusterName(contexts[0])
	}

	return &Fleet{Fleet: f, current: cur}
}

// fleetConn is the part of a client.Connection a session looks at.
type fleetConn struct {
	client.Connection

	ctx  string
	down bool
}

func (c *fleetConn) ActiveContext() string { return c.ctx }

func (c *fleetConn) ConnectionOK() bool { return !c.down }

func (*fleetConn) Config() *client.Config { return nil }
