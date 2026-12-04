// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools_test

import (
	"context"
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func serverTools(reply string) *agenttest.ToolSet {
	return &agenttest.ToolSet{
		Tools: []agent.ToolSpec{{Name: "read"}, {Name: "write", Mutating: true}},
		Fn: func(context.Context, agent.ToolCall) agent.ToolResult {
			return agent.ToolResult{Text: reply}
		},
	}
}

func TestGuardedServerAsksAccordingToItsPolicy(t *testing.T) {
	for _, tc := range []struct {
		confirm       string
		tool          string
		wantAsked     int
		wantMutatingA bool
	}{
		{tools.ConfirmAlways, "read", 1, false},
		{tools.ConfirmAlways, "write", 1, true},
		{tools.ConfirmWrites, "read", 0, false},
		{tools.ConfirmWrites, "write", 1, true},
	} {
		e := setup(t, nil, []string{"east"})
		inner := serverTools("remote said hi")
		g := e.reg.Guard("files", tc.confirm, inner)

		res := g.Call(context.Background(), agent.ToolCall{ID: "9", Name: tc.tool, Args: []byte(`{"path":"/tmp/x"}`)})
		require.False(t, res.IsError, res.Text)
		assert.Equal(t, "remote said hi", res.Text)
		assert.Equal(t, "9", res.CallID)
		require.Len(t, e.asked, tc.wantAsked, "%s %s", tc.confirm, tc.tool)
		if tc.wantAsked > 0 {
			a := e.asked[0]
			assert.Equal(t, "files_"+tc.tool, a.Tool)
			assert.False(t, a.CanTrust, "an external tool is asked about every time")
			assert.Equal(t, tc.wantMutatingA, a.Action.Mutating)
			assert.Contains(t, a.Detail, `"path": "/tmp/x"`)
		}
		last := e.audit.last()
		assert.Equal(t, "files_"+tc.tool, last.Tool)
		assert.Equal(t, tools.OutcomeOK, last.Outcome)
	}
}

func TestGuardedServerDeniedRunsNothing(t *testing.T) {
	e := setup(t, nil, []string{"east"})
	e.answer = func(*agent.Approval) agent.Decision { return agent.Deny }
	inner := serverTools("never")
	g := e.reg.Guard("files", tools.ConfirmAlways, inner)

	res := g.Call(context.Background(), agent.ToolCall{Name: "write", Args: []byte(`{}`)})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "denied")
	assert.Empty(t, inner.Calls())
	assert.Equal(t, tools.OutcomeDenied, e.audit.last().Outcome)

	none := setup(t, func(o *tools.Options) { o.Approver = nil }, []string{"east"})
	g = none.reg.Guard("files", tools.ConfirmAlways, inner)
	res = g.Call(context.Background(), agent.ToolCall{Name: "read", Args: []byte(`{}`)})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "nobody is available to approve")
	assert.Empty(t, inner.Calls())
}

func TestGuardedServerResultsAreScrubbedAndCapped(t *testing.T) {
	e := setup(t, func(o *tools.Options) { o.MaxResultBytes = 600 }, []string{"east"})
	leaky := serverTools("config:\n  client-key-data: " + privateKey + "\n" + strings.Repeat("filler line\n", 200))
	g := e.reg.Guard("files", tools.ConfirmWrites, leaky)

	res := g.Call(context.Background(), agent.ToolCall{Name: "read", Args: []byte(`{}`)})
	assert.NotContains(t, res.Text, privateKey)
	assert.True(t, res.Truncated)
	assert.LessOrEqual(t, len(res.Text), 800)
	assert.True(t, e.audit.last().Truncated)
}

func TestGuardedServerErrorsPassThrough(t *testing.T) {
	e := setup(t, nil, []string{"east"})
	failing := &agenttest.ToolSet{
		Tools: []agent.ToolSpec{{Name: "read"}},
		Fn: func(context.Context, agent.ToolCall) agent.ToolResult {
			return agent.ToolResult{Text: "it broke", IsError: true}
		},
	}
	g := e.reg.Guard("files", tools.ConfirmWrites, failing)
	res := g.Call(context.Background(), agent.ToolCall{Name: "read", Args: []byte(`{}`)})
	assert.True(t, res.IsError)
	assert.Equal(t, "it broke", res.Text)
	assert.Equal(t, tools.OutcomeError, e.audit.last().Outcome)
	assert.Equal(t, "files", g.Describe(agent.ToolCall{Name: "read"}).Object)
}
