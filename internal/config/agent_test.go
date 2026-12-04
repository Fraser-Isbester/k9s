// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func validAgent() *config.Agent {
	return &config.Agent{Provider: config.AgentProviderAnthropic, Model: "test-model"}
}

func TestAgentValidateDefaults(t *testing.T) {
	a := validAgent()
	require.NoError(t, a.Validate())

	assert.Equal(t, "https://api.anthropic.com", a.BaseURL)
	assert.Equal(t, config.DefaultAgentMaxTokens, a.MaxTokens)
	assert.Equal(t, config.DefaultAgentMaxSteps, a.MaxSteps)
	assert.Equal(t, config.DefaultAgentContextBudget, a.ContextBudget)
	assert.Equal(t, config.DefaultAgentMaxResultBytes, a.MaxResultBytes)
	assert.Equal(t, 120*time.Second, a.Timeout())
	assert.True(t, a.WritesEnabled())
	assert.Equal(t, "agent-audit.log", filepath.Base(a.AuditLog))
	assert.Equal(t, filepath.Dir(config.AppLogFile), filepath.Dir(a.AuditLog))

	o := &config.Agent{Provider: config.AgentProviderOpenAI, Model: "test-model"}
	require.NoError(t, o.Validate())
	assert.Equal(t, "https://api.openai.com/v1", o.BaseURL)

	off := false
	a.Writes = &off
	assert.False(t, a.WritesEnabled())
}

func TestAgentValidate(t *testing.T) {
	uu := map[string]struct {
		mod func(*config.Agent)
		err string
	}{
		"ok":            {mod: func(*config.Agent) {}},
		"bad-provider":  {mod: func(a *config.Agent) { a.Provider = "other" }, err: "provider must be"},
		"no-model":      {mod: func(a *config.Agent) { a.Model = " " }, err: "model is required"},
		"both-keys":     {mod: func(a *config.Agent) { a.APIKeyEnv, a.APIKeyCommand = "A_KEY", "cmd" }, err: "mutually exclusive"},
		"key-env":       {mod: func(a *config.Agent) { a.APIKeyEnv = "A_KEY" }},
		"key-command":   {mod: func(a *config.Agent) { a.APIKeyCommand = "pass show k" }},
		"literal-key":   {mod: func(a *config.Agent) { a.APIKeyEnv = "sk-not-a-real-key" }, err: "not a key"},
		"http-loopback": {mod: func(a *config.Agent) { a.BaseURL = "http://127.0.0.1:11434/v1" }},
		"http-remote":   {mod: func(a *config.Agent) { a.BaseURL = "http://example.com/v1" }},
		"ftp":           {mod: func(a *config.Agent) { a.BaseURL = "ftp://example.com" }, err: "http or https"},
		"no-host":       {mod: func(a *config.Agent) { a.BaseURL = "/v1" }, err: "not a valid URL"},
		"auth-header":   {mod: func(a *config.Agent) { a.Headers = map[string]string{"Authorization": "x"} }, err: "apiKeyEnv or apiKeyCommand"},
		"x-api-key":     {mod: func(a *config.Agent) { a.Headers = map[string]string{"X-API-Key": "x"} }, err: "carries a credential"},
		"other-header":  {mod: func(a *config.Agent) { a.Headers = map[string]string{"x-team": "x"} }},
		"steps-0":       {mod: func(a *config.Agent) { a.MaxSteps = -1 }, err: "maxSteps"},
		"steps-65":      {mod: func(a *config.Agent) { a.MaxSteps = 65 }, err: "maxSteps"},
		"budget":        {mod: func(a *config.Agent) { a.ContextBudget = 10 }, err: "contextBudget"},
		"result-low":    {mod: func(a *config.Agent) { a.MaxResultBytes = 100 }, err: "maxResultBytes"},
		"result-high":   {mod: func(a *config.Agent) { a.MaxResultBytes = 2 << 20 }, err: "maxResultBytes"},
		"timeout":       {mod: func(a *config.Agent) { a.RequestTimeout = "soon" }, err: "requestTimeout"},
		"tokens-param":  {mod: func(a *config.Agent) { a.MaxTokensParam = "limit" }, err: "maxTokensParam"},
		"server-name":   {mod: func(a *config.Agent) { a.MCPServers = []config.MCPServer{{Name: "Bad_1", Command: "x"}} }, err: "must match"},
		"server-long": {mod: func(a *config.Agent) {
			a.MCPServers = []config.MCPServer{{Name: "abcdefghijklmnopqrstuvwxyz", Command: "x"}}
		}, err: "must match"},
		"server-dup": {mod: func(a *config.Agent) {
			a.MCPServers = []config.MCPServer{{Name: "a", Command: "x"}, {Name: "a", Command: "y"}}
		}, err: "defined twice"},
		"server-no-command": {mod: func(a *config.Agent) { a.MCPServers = []config.MCPServer{{Name: "a"}} }, err: "no command"},
		"server-confirm": {mod: func(a *config.Agent) {
			a.MCPServers = []config.MCPServer{{Name: "a", Command: "x", Confirm: "never"}}
		}, err: "always or writes"},
		"server-timeout": {mod: func(a *config.Agent) {
			a.MCPServers = []config.MCPServer{{Name: "a", Command: "x", Timeout: "-1s"}}
		}, err: "timeout"},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			a := validAgent()
			u.mod(a)
			err := a.Validate()
			if u.err == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), u.err)
		})
	}
}

func TestAgentLiteralKeyNotEchoed(t *testing.T) {
	a := validAgent()
	a.APIKeyEnv = "sk-not-a-real-key"

	err := a.Validate()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "sk-not-a-real-key")
}

func TestAgentServerDefaults(t *testing.T) {
	a := validAgent()
	a.MCPServers = []config.MCPServer{{Name: "docs", Command: "x"}, {Name: "slow", Command: "y", Timeout: "2m"}}
	require.NoError(t, a.Validate())

	assert.Equal(t, "always", a.MCPServers[0].Confirm)
	assert.Equal(t, config.DefaultMCPServerTimeout, a.MCPServers[0].CallTimeout())
	assert.Equal(t, 2*time.Minute, a.MCPServers[1].CallTimeout())
}

func TestK9sAgentConfig(t *testing.T) {
	k := new(config.K9s)
	assert.Nil(t, k.AgentConfig())
	require.NoError(t, k.AgentError())

	yes := true
	k.Agent = &config.Agent{
		Provider:   config.AgentProviderOpenAI,
		Model:      "test-model",
		Headers:    map[string]string{"x-team": "a"},
		Writes:     &yes,
		MCPServers: []config.MCPServer{{Name: "a", Command: "x", Args: []string{"1"}}},
	}
	c := k.AgentConfig()
	require.NotNil(t, c)
	assert.NotSame(t, k.Agent, c)

	c.Headers["x-team"] = "b"
	c.MCPServers[0].Args[0] = "2"
	*c.Writes = false
	assert.Equal(t, "a", k.Agent.Headers["x-team"])
	assert.Equal(t, "1", k.Agent.MCPServers[0].Args[0])
	assert.True(t, *k.Agent.Writes)
}

func TestK9sAgentValidateKeepsError(t *testing.T) {
	k := mock.NewMockConfig(t).K9s
	k.Agent = &config.Agent{Provider: "other", Model: "test-model"}
	k.Validate(mock.NewMockConnection(), "", "")

	require.Error(t, k.AgentError())
	assert.Contains(t, k.AgentError().Error(), "provider")
	assert.NotNil(t, k.AgentConfig())

	k.Agent.Provider = config.AgentProviderOpenAI
	k.Validate(mock.NewMockConnection(), "", "")
	require.NoError(t, k.AgentError())
	assert.Equal(t, config.DefaultAgentMaxSteps, k.AgentConfig().MaxSteps)
}

func TestK9sAgentMerge(t *testing.T) {
	a := new(config.K9s)
	b := new(config.K9s)
	a.Merge(b)
	assert.Nil(t, a.Agent)

	b.Agent = validAgent()
	a.Merge(b)
	require.NotNil(t, a.Agent)
	assert.Equal(t, "test-model", a.Agent.Model)
}

func TestAgentYAMLRoundTrip(t *testing.T) {
	const doc = `
agent:
  provider: openai
  model: test-model
  apiKeyCommand: pass show agent/key
  writes: false
  mcpServers:
    - name: docs
      command: /bin/true
      passEnv: [HOME]
`
	var k config.K9s
	require.NoError(t, yaml.Unmarshal([]byte(doc), &k))
	require.NotNil(t, k.Agent)
	assert.Equal(t, "pass show agent/key", k.Agent.APIKeyCommand)
	assert.False(t, k.Agent.WritesEnabled())
	assert.Equal(t, []string{"HOME"}, k.Agent.MCPServers[0].PassEnv)
}
