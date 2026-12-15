// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package loop_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/agent/loop"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// anthropicToolUse is a stream in which the model calls a tool.
func anthropicToolUse(name, input string) string {
	in, _ := json.Marshal(input)

	return fmt.Sprintf(`event: message_start
data: {"type":"message_start","message":{"id":"m","type":"message","role":"assistant","content":[],"usage":{"input_tokens":10,"output_tokens":1}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":%q,"input":{}}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":%s}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}

event: message_stop
data: {"type":"message_stop"}

`, name, in)
}

const anthropicDone = `event: message_start
data: {"type":"message_start","message":{"id":"m2","type":"message","role":"assistant","content":[],"usage":{"input_tokens":20,"output_tokens":1}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Done."}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}

event: message_stop
data: {"type":"message_stop"}

`

type recordedModel struct {
	srv *httptest.Server

	mx     sync.Mutex
	bodies []string
}

// newModel serves the streams in order, recording the requests.
func newModel(t *testing.T, streams ...string) *recordedModel {
	t.Helper()

	m := &recordedModel{}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		m.mx.Lock()
		n := len(m.bodies)
		m.bodies = append(m.bodies, string(raw))
		m.mx.Unlock()
		_, _ = w.Write([]byte(streams[min(n, len(streams)-1)]))
	}))
	t.Cleanup(m.srv.Close)

	return m
}

// request returns what the model was sent: the system prompt, the tools and
// the messages, as plain text.
func (m *recordedModel) request(t *testing.T, i int) string {
	t.Helper()
	m.mx.Lock()
	defer m.mx.Unlock()

	var body any
	require.NoError(t, json.Unmarshal([]byte(m.bodies[i]), &body))
	var out strings.Builder
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	require.NoError(t, enc.Encode(body))

	return out.String()
}

func TestOpenRunsTheFleetTools(t *testing.T) {
	east := fakecluster.New(t, fakecluster.Options{Name: "east"})
	east.Add(fakecluster.Pod("default", "web-east"))
	west := fakecluster.New(t, fakecluster.Options{Name: "west"})
	west.Add(fakecluster.Pod("default", "web-west"))
	kc := fakecluster.Kubeconfig(t, east, west)
	f := fleet.New(fakecluster.Config(t, kc, "east"), fleet.Options{DialTimeout: 5 * time.Second})
	t.Cleanup(f.Close)
	require.NoError(t, f.Dial(context.Background(), "east", "west"))

	model := newModel(t,
		anthropicToolUse("list_resources", `{"cluster":"west","resource":"pods","namespace":"default"}`),
		anthropicDone,
	)
	writes := false
	cfg := &config.Agent{
		Provider: config.AgentProviderAnthropic, Model: "test-model", BaseURL: model.srv.URL,
		Writes: &writes, AuditLog: filepath.Join(t.TempDir(), "audit.log"),
	}
	require.NoError(t, cfg.Validate())
	t.Setenv("ANTHROPIC_API_KEY", "k")
	cfg.APIKeyEnv = "ANTHROPIC_API_KEY"

	conv, err := loop.Open(context.Background(), agent.Deps{
		Config: cfg, Fleet: currentFleet{f, "east"},
		ReadOnly: func(c string) bool { return c == "west" },
		Aliases:  func() map[string]string { return map[string]string{"west": "prod-w"} },
		Approver: agenttest.Always(agent.Deny),
		View: agenttest.ViewFunc(func(context.Context) (agent.ViewSnapshot, error) {
			return agent.ViewSnapshot{Command: "pods", GVR: "v1/pods", Namespace: "default"}, nil
		}),
		AuditPath: cfg.AuditLog, Source: "panel",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conv.Close() })

	info := conv.Info()
	assert.Equal(t, "anthropic", info.Provider)
	assert.Equal(t, "test-model", info.Model)
	assert.False(t, info.WritesEnabled)
	assert.Contains(t, info.Endpoint, "127.0.0.1")
	assert.Equal(t, 14, info.Tools, "thirteen reads and the view, no writes")

	ended := make(chan agent.Event, 1)
	conv.Subscribe(func(ev agent.Event) {
		if ev.Kind == agent.EventTurnEnded {
			ended <- ev
		}
	})
	require.NoError(t, conv.Submit("what runs in prod-w?"))
	select {
	case ev := <-ended:
		require.NoError(t, ev.Err)
		assert.Equal(t, agent.StopEnd, ev.Stop)
	case <-time.After(10 * time.Second):
		t.Fatal("the turn did not end")
	}

	first := model.request(t, 0)
	assert.Contains(t, first, "<k9s>")
	assert.Contains(t, first, "west (alias prod-w): live, read-only")
	assert.Contains(t, first, "east: live, current context")
	assert.Contains(t, first, "the user is looking at: pods in namespace default")
	assert.Contains(t, first, "what runs in prod-w?")
	assert.NotContains(t, first, "scale", "no write tools were offered")

	second := model.request(t, 1)
	assert.Contains(t, second, "web-west")
	assert.NotContains(t, second, "web-east")
	assert.Equal(t, len(east.Requests()), countGets(east), "east saw reads only")

	raw, err := os.ReadFile(cfg.AuditLog)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"tool":"list_resources"`)
	assert.Contains(t, string(raw), `"cluster":"west"`)
	assert.Contains(t, string(raw), `"source":"panel"`)
}

func countGets(c *fakecluster.Cluster) int {
	n := 0
	for _, r := range c.Requests() {
		if r.Method == http.MethodGet {
			n++
		}
	}

	return n
}

func TestOpenRefusesChangesWithoutAnAuditLog(t *testing.T) {
	cfg := &config.Agent{Provider: config.AgentProviderAnthropic, Model: "m", BaseURL: "http://127.0.0.1:1"}
	require.NoError(t, cfg.Validate())
	cfg.AuditLog = ""

	_, err := loop.Open(context.Background(), agent.Deps{Config: cfg, Fleet: agenttest.NewFleet("east")})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "audit log")

	off := false
	cfg.Writes = &off
	conv, err := loop.Open(context.Background(), agent.Deps{Config: cfg, Fleet: agenttest.NewFleet("east")})
	require.NoError(t, err, "read only needs no audit log")
	require.NoError(t, conv.Close())

	_, err = loop.Open(context.Background(), agent.Deps{})
	require.Error(t, err)
}

// The mesh tools look where Istio is installed, which the config tells.
func TestOpenPassesTheIstioRootNamespace(t *testing.T) {
	const rootNS, peerToken = "mesh-root", "peer-token-not-to-be-seen" //nolint:gosec // a made-up value the test looks for in the output.
	east := fakecluster.New(t, fakecluster.Options{Name: "east"})
	east.Add(fakecluster.NewObject("v1", "Namespace", "", rootNS))
	remote := fakecluster.NewObject("v1", "Secret", rootNS, "istio-remote-secret-west")
	remote.SetLabels(map[string]string{"istio/multiCluster": "true"})
	remote.Object["data"] = map[string]any{"west": base64.StdEncoding.EncodeToString([]byte(`apiVersion: v1
kind: Config
clusters:
- name: remote
  cluster: {server: "https://10.9.8.7:6443"}
contexts:
- name: remote
  context: {cluster: remote, user: remote}
current-context: remote
users:
- name: remote
  user: {token: ` + peerToken + `}
`))}
	east.Add(remote)
	f := fleet.New(fakecluster.Config(t, fakecluster.Kubeconfig(t, east), "east"), fleet.Options{DialTimeout: 5 * time.Second})
	t.Cleanup(f.Close)
	require.NoError(t, f.Dial(context.Background(), "east"))

	model := newModel(t, anthropicToolUse("mesh_identity", `{"cluster":"east"}`), anthropicDone)
	writes := false
	cfg := &config.Agent{
		Provider: config.AgentProviderAnthropic, Model: "test-model", BaseURL: model.srv.URL,
		Writes: &writes, AuditLog: filepath.Join(t.TempDir(), "audit.log"),
	}
	require.NoError(t, cfg.Validate())
	t.Setenv("ANTHROPIC_API_KEY", "k")
	cfg.APIKeyEnv = "ANTHROPIC_API_KEY"

	open := func(ns string) string {
		conv, err := loop.Open(context.Background(), agent.Deps{
			Config: cfg, Fleet: currentFleet{f, "east"}, RootNS: ns,
			ReadOnly: func(string) bool { return false },
			Aliases:  func() map[string]string { return nil },
			Approver: agenttest.Always(agent.Deny), AuditPath: cfg.AuditLog, Source: "panel",
		})
		require.NoError(t, err)
		defer func() { _ = conv.Close() }()

		ended := make(chan agent.Event, 1)
		conv.Subscribe(func(ev agent.Event) {
			if ev.Kind == agent.EventTurnEnded {
				ended <- ev
			}
		})
		require.NoError(t, conv.Submit("which peers does east know?"))
		select {
		case ev := <-ended:
			require.NoError(t, ev.Err)
		case <-time.After(10 * time.Second):
			t.Fatal("the turn did not end")
		}

		return model.request(t, 1)
	}

	got := open(rootNS)
	assert.Contains(t, got, "istio-remote-secret-west")
	assert.Contains(t, got, "https://10.9.8.7:6443")
	assert.NotContains(t, got, peerToken)
}

// currentFleet is a fleet whose current context is a given member.
type currentFleet struct {
	*fleet.Fleet
	current fleet.ClusterName
}

func (f currentFleet) Current() *fleet.Session {
	s, _ := f.Get(f.current)

	return s
}

func TestSystemPromptTerseOps(t *testing.T) {
	p := loop.SystemPrompt("")
	assert.Contains(t, p, "3-5 lines")
	assert.Contains(t, p, "Lead with the answer")
	assert.Contains(t, p, "No pleasantries")
}

type fakeNav struct {
	got agent.NavTarget
}

func (f *fakeNav) Navigate(_ context.Context, target *agent.NavTarget) error {
	f.got = *target
	return nil
}

func TestOpenWiresNavigateView(t *testing.T) {
	cfg := &config.Agent{
		Provider: "anthropic", Model: "claude-test", BaseURL: "http://127.0.0.1:1",
		APIKeyEnv: "K9S_TEST_NAV_KEY", //nolint:gosec // test fixture env var name.
		AuditLog:  filepath.Join(t.TempDir(), "audit.jsonl"),
	}
	t.Setenv("K9S_TEST_NAV_KEY", "test-key")

	nav := &fakeNav{}
	conv, err := loop.Open(context.Background(), agent.Deps{
		Config:    cfg,
		Navigator: nav,
		Approver:  agenttest.Always(agent.Deny),
		Source:    "panel",
	})
	require.NoError(t, err)
	defer func() { _ = conv.Close() }()

	// With Navigator set, navigate_view is included in the conversation's tool count.
	convNoNav, err := loop.Open(context.Background(), agent.Deps{
		Config:   cfg,
		Approver: agenttest.Always(agent.Deny),
		Source:   "panel",
	})
	require.NoError(t, err)
	defer func() { _ = convNoNav.Close() }()

	assert.Equal(t, convNoNav.Info().Tools+1, conv.Info().Tools)
}
