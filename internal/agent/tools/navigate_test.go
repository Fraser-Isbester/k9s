// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeNavigator struct {
	got []agent.NavTarget
	err error
}

func (f *fakeNavigator) Navigate(_ context.Context, target *agent.NavTarget) error {
	f.got = append(f.got, *target)
	return f.err
}

func TestNavigateToolsNil(t *testing.T) {
	assert.Nil(t, tools.NewNavigateTools(nil))
}

func TestNavigateToolsSpecsAndDescribe(t *testing.T) {
	nav := &fakeNavigator{}
	nt := tools.NewNavigateTools(nav)
	require.NotNil(t, nt)

	specs := nt.Specs()
	require.Len(t, specs, 1)
	assert.Equal(t, "navigate_view", specs[0].Name)
	assert.False(t, specs[0].Mutating)
	assert.True(t, json.Valid(specs[0].InputSchema))

	act := nt.Describe(agent.ToolCall{
		Name: "navigate_view",
		Args: json.RawMessage(`{"view":"logs","cluster":"east","namespace":"prod","resource":"api-0","filter":"error"}`),
	})
	assert.Equal(t, "navigate", act.Verb)
	assert.Equal(t, "east", act.Cluster)
	assert.Equal(t, "logs prod/api-0 /error", act.Object)
}

func TestNavigateToolsCall(t *testing.T) {
	nav := &fakeNavigator{}
	nt := tools.NewNavigateTools(nav)

	res := nt.Call(context.Background(), agent.ToolCall{
		ID:   "c1",
		Name: "navigate_view",
		Args: json.RawMessage(`{"view":"pods","cluster":"east","namespace":"default","filter":"web"}`),
	})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, "view=pods")
	assert.Contains(t, res.Text, "cluster=east")
	assert.Contains(t, res.Text, "namespace=default")
	assert.Contains(t, res.Text, "filter=web")
	require.Len(t, nav.got, 1)
	assert.Equal(t, agent.NavTarget{
		View:      "pods",
		Cluster:   "east",
		Namespace: "default",
		Filter:    "web",
	}, nav.got[0])

	// Missing view is an error.
	res = nt.Call(context.Background(), agent.ToolCall{
		ID:   "c2",
		Name: "navigate_view",
		Args: json.RawMessage(`{"cluster":"east"}`),
	})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "view is required")

	// Navigator error is surfaced.
	nav.err = errors.New("unknown view")
	res = nt.Call(context.Background(), agent.ToolCall{
		ID:   "c3",
		Name: "navigate_view",
		Args: json.RawMessage(`{"view":"bogus"}`),
	})
	assert.True(t, res.IsError)
	assert.Contains(t, res.Text, "unknown view")
}
