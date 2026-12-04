// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package loop_test

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/agent/loop"
	"github.com/derailed/k9s/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOpenStartsExternalToolServers(t *testing.T) {
	model := newModel(t,
		anthropicToolUse("echo_hello", `{}`),
		anthropicToolUse("echo_danger", `{}`),
		anthropicDone,
	)
	cfg := &config.Agent{ //nolint:gosec // the key is read from the environment, which the test sets.
		Provider: config.AgentProviderAnthropic, Model: "test-model", BaseURL: model.srv.URL,
		AuditLog: filepath.Join(t.TempDir(), "audit.log"), APIKeyEnv: "ANTHROPIC_API_KEY",
		MCPServers: []config.MCPServer{
			{Name: "echo", Command: os.Args[0], Args: []string{"-test.run=^$"}, Env: map[string]string{envServer: "1"}, Confirm: "writes"},
			{Name: "ghost", Command: "/no/such/program"},
			{Name: "off", Command: "/no/such/program", Disabled: true},
		},
	}
	t.Setenv("ANTHROPIC_API_KEY", "k")
	require.NoError(t, cfg.Validate())

	var (
		mx    sync.Mutex
		asked []string
	)
	conv, err := loop.Open(context.Background(), agent.Deps{
		Config: cfg, Fleet: agenttest.NewFleet("east"),
		Approver: agenttest.ApproverFunc(func(_ context.Context, a *agent.Approval) (agent.Decision, error) {
			mx.Lock()
			defer mx.Unlock()
			asked = append(asked, a.Tool)

			return agent.Deny, nil
		}),
		Source: "panel",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conv.Close() })

	require.Eventually(t, func() bool {
		var up, broken bool
		for _, s := range conv.Info().Servers {
			up = up || (s.Name == "echo" && s.Tools == 2 && s.Err == nil)
			broken = broken || (s.Name == "ghost" && s.Err != nil)
		}

		return up && broken
	}, 20*time.Second, 20*time.Millisecond, "one server is up and one is reported broken")
	assert.Len(t, conv.Info().Servers, 2, "the disabled server is not started")

	ended := make(chan agent.Event, 1)
	conv.Subscribe(func(ev agent.Event) {
		if ev.Kind == agent.EventTurnEnded {
			ended <- ev
		}
	})
	require.NoError(t, conv.Submit("use the helper"))
	select {
	case ev := <-ended:
		require.NoError(t, ev.Err)
	case <-time.After(20 * time.Second):
		t.Fatal("the turn did not end")
	}

	assert.Contains(t, model.request(t, 0), "echo_hello")
	assert.Contains(t, model.request(t, 0), "echo_danger")
	assert.NotContains(t, model.request(t, 0), "ghost_")
	assert.Contains(t, model.request(t, 1), "hello from the server", "a read-only tool of a server that confirms writes runs unasked")
	mx.Lock()
	defer mx.Unlock()
	assert.Equal(t, []string{"echo_danger"}, asked, "only the risky tool asked")
	assert.Contains(t, model.request(t, 2), "denied")
}
