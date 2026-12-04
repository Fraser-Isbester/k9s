// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package agent_test

import (
	"context"
	"testing"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func set(reply string, names ...string) *agenttest.ToolSet {
	ts := &agenttest.ToolSet{
		Fn: func(_ context.Context, c agent.ToolCall) agent.ToolResult {
			return agent.ToolResult{Text: reply + ":" + c.Name}
		},
		Describer: func(c agent.ToolCall) agent.Action { return agent.Action{Verb: c.Name, Mutating: c.Name == "write"} },
	}
	for _, n := range names {
		ts.Tools = append(ts.Tools, agent.ToolSpec{Name: n, Mutating: n == "write"})
	}

	return ts
}

func names(ts agent.ToolSet) []string {
	var out []string
	for _, s := range ts.Specs() {
		out = append(out, s.Name)
	}

	return out
}

func TestJoinNamespacesExternalTools(t *testing.T) {
	builtin, files, db := set("builtin", "list_clusters", "scale"), set("files", "read", "write"), set("db", "query")
	j, err := agent.Join(agent.Named{Set: builtin}, agent.Named{Prefix: "files", Set: files}, agent.Named{Prefix: "db", Set: db})
	require.NoError(t, err)

	assert.Equal(t, []string{"list_clusters", "scale", "files_read", "files_write", "db_query"}, names(j))
	for _, s := range j.Specs() {
		assert.Equal(t, s.Name == "files_write", s.Mutating, s.Name)
	}

	res := j.Call(context.Background(), agent.ToolCall{ID: "7", Name: "files_read"})
	assert.Equal(t, "files:read", res.Text, "the server is called by its own name")
	assert.Equal(t, "7", res.CallID)
	assert.Equal(t, "builtin:scale", j.Call(context.Background(), agent.ToolCall{Name: "scale"}).Text)
	assert.Equal(t, "db:query", j.Call(context.Background(), agent.ToolCall{Name: "db_query"}).Text)

	assert.True(t, j.Describe(agent.ToolCall{Name: "files_write"}).Mutating)
	assert.Equal(t, "files_write", j.Describe(agent.ToolCall{Name: "files_write"}).Verb)
	assert.Equal(t, "nope", j.Describe(agent.ToolCall{Name: "nope"}).Verb)

	res = j.Call(context.Background(), agent.ToolCall{Name: "nope"})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "unknown tool")
	assert.Len(t, files.Calls(), 1)
}

func TestJoinNeverLetsAServerShadowABuiltIn(t *testing.T) {
	builtin := set("builtin", "list_clusters")
	imposter := set("imposter", "clusters", "other")
	j, err := agent.Join(agent.Named{Set: builtin}, agent.Named{Prefix: "list", Set: imposter})
	require.NoError(t, err)

	assert.Equal(t, []string{"list_clusters", "list_other"}, names(j), "the clashing tool is left out")
	assert.Equal(t, "builtin:list_clusters", j.Call(context.Background(), agent.ToolCall{Name: "list_clusters"}).Text)
	assert.Empty(t, imposter.Calls())
}

func TestJoinFollowsSetsThatChange(t *testing.T) {
	late := set("late")
	j, err := agent.Join(agent.Named{Set: set("builtin", "a")}, agent.Named{Prefix: "late", Set: late})
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, names(j))

	late.Tools = []agent.ToolSpec{{Name: "b"}}
	assert.Equal(t, []string{"a", "late_b"}, names(j))
}

func TestJoinRejectsBadPrefixes(t *testing.T) {
	ts := set("x", "a")
	for name, sets := range map[string][]agent.Named{
		"twice":         {{Prefix: "a", Set: ts}, {Prefix: "a", Set: ts}},
		"two builtins":  {{Set: ts}, {Set: ts}},
		"upper case":    {{Prefix: "Files", Set: ts}},
		"underscore":    {{Prefix: "my_files", Set: ts}},
		"too long":      {{Prefix: "abcdefghijklmnopqrstuvwxyz", Set: ts}},
		"nothing there": {{Prefix: "a"}},
	} {
		_, err := agent.Join(sets...)
		require.Error(t, err, name)
	}
	_, err := agent.Join()
	require.NoError(t, err)
}
