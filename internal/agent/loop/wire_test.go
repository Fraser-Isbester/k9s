// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package loop_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/provider"
	"github.com/derailed/k9s/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLoopOverTheWire runs a turn against recorded streams of both protocols.
func TestLoopOverTheWire(t *testing.T) {
	uu := map[string]struct {
		kind  string
		files []string
	}{
		"anthropic": {config.AgentProviderAnthropic, []string{"anthropic_tool_split.sse", "anthropic_text.sse"}},
		"openai":    {config.AgentProviderOpenAI, []string{"openai_parallel.sse", "openai_text.sse"}},
	}
	for name, u := range uu {
		t.Run(name, func(t *testing.T) {
			var n atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				raw, err := os.ReadFile(filepath.Join("..", "provider", "testdata", u.files[min(int(n.Add(1))-1, len(u.files)-1)]))
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				_, _ = w.Write(raw)
			}))
			t.Cleanup(srv.Close)

			cfg := &config.Agent{Provider: u.kind, Model: "test-model", BaseURL: srv.URL}
			require.NoError(t, cfg.Validate())
			p, err := provider.New(cfg, nil)
			require.NoError(t, err)

			ts := toolSet(func(context.Context, agent.ToolCall) agent.ToolResult {
				return agent.ToolResult{Text: "ok"}
			}, "list_resources", "get_resource", "list_clusters")
			c, r := newConv(t, p, ts)

			require.NoError(t, c.Submit("look"))
			end := r.waitEnd(t)
			assert.Equal(t, agent.StopEnd, end.Stop)
			require.NoError(t, end.Err)
			assert.NotEmpty(t, entries(c, agent.EntryTool))
			assert.NotEmpty(t, ts.Calls())
			assert.Equal(t, "Hello, world", entries(c, agent.EntryAssistant)[len(entries(c, agent.EntryAssistant))-1].Text)
		})
	}
}
