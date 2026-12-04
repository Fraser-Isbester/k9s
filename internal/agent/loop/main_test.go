// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package loop_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/agent/mcp"
)

const envServer = "K9S_TEST_MCP_SERVER"

// TestMain lets the test binary be the tool server that the conversation is
// configured to start.
func TestMain(m *testing.M) {
	if os.Getenv(envServer) == "" {
		os.Exit(m.Run())
	}
	ts := &agenttest.ToolSet{
		Tools: []agent.ToolSpec{
			{Name: "hello", Description: "Say hello.", InputSchema: json.RawMessage(`{"type":"object"}`)},
			{Name: "danger", Description: "Do something risky.", InputSchema: json.RawMessage(`{"type":"object"}`), Mutating: true},
		},
		Fn: func(_ context.Context, c agent.ToolCall) agent.ToolResult {
			return agent.ToolResult{Text: c.Name + " from the server"}
		},
	}
	if err := mcp.Serve(context.Background(), ts, mcp.NewStdio(os.Stdin, os.Stdout), mcp.Implementation{Name: "helper"}); err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}
