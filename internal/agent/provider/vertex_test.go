// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package provider

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"cloud.google.com/go/auth"
	"github.com/derailed/k9s/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeADC struct{ token string }

func (f fakeADC) Token(context.Context) (*auth.Token, error) {
	return &auth.Token{Value: f.token, Expiry: time.Now().Add(time.Hour)}, nil
}

func withADC(t *testing.T, tp auth.TokenProvider, err error) {
	t.Helper()
	old := detectADC
	detectADC = func() (auth.TokenProvider, error) { return tp, err }
	t.Cleanup(func() { detectADC = old })
}

// vertexCfg points a Vertex configuration at the test server.
func vertexCfg(t *testing.T, kind, model, url string) *config.Agent {
	t.Helper()
	c := &config.Agent{Provider: kind, Model: model, BaseURL: url, Vertex: &config.AgentVertex{Project: "proj"}}
	require.NoError(t, c.Validate())

	return c
}

func TestVertexClaude(t *testing.T) {
	withADC(t, fakeADC{token: "ya29.tok"}, nil)
	rp := newReplay(t, fixture("anthropic_text.sse"))
	p := newProvider(t, vertexCfg(t, config.AgentProviderAnthropic, "claude-opus-5-5", rp.srv.URL))

	_, err := run(t, p, &simpleReq)
	require.NoError(t, err)

	r := rp.requests()[0]
	assert.Equal(t, "/publishers/anthropic/models/claude-opus-5-5:streamRawPredict", r.Path)
	assert.Equal(t, "Bearer ya29.tok", r.Header.Get("Authorization"))
	assert.Empty(t, r.Header.Get("x-api-key"))
	var body map[string]any
	require.NoError(t, json.Unmarshal(r.Body, &body))
	assert.NotContains(t, body, "model", "Vertex takes the model in the url")
	assert.Equal(t, "vertex-2023-10-16", body["anthropic_version"])
}

func TestVertexGemini(t *testing.T) {
	withADC(t, fakeADC{token: "ya29.tok"}, nil)
	rp := newReplay(t, fixture("openai_text.sse"))
	p := newProvider(t, vertexCfg(t, config.AgentProviderOpenAI, "gemini-x-pro", rp.srv.URL))

	_, err := run(t, p, &simpleReq)
	require.NoError(t, err)

	r := rp.requests()[0]
	assert.Equal(t, "/endpoints/openapi/chat/completions", r.Path)
	assert.Equal(t, "Bearer ya29.tok", r.Header.Get("Authorization"))
	var body map[string]any
	require.NoError(t, json.Unmarshal(r.Body, &body))
	assert.Equal(t, "google/gemini-x-pro", body["model"])
}

func TestVertexWithoutCredentials(t *testing.T) {
	withADC(t, nil, errors.New("not found"))
	rp := newReplay(t, fixture("anthropic_text.sse"))
	p := newProvider(t, vertexCfg(t, config.AgentProviderAnthropic, "claude-opus-5-5", rp.srv.URL))

	_, err := run(t, p, &simpleReq)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "gcloud auth application-default login")
	assert.Empty(t, rp.requests())
}

func TestVertexConfig(t *testing.T) {
	c := &config.Agent{Provider: config.AgentProviderAnthropic, Model: "m", Vertex: &config.AgentVertex{Project: "p"}}
	require.NoError(t, c.Validate())
	assert.Equal(t, "global", c.Vertex.Region)
	assert.Equal(t, "https://aiplatform.googleapis.com/v1/projects/p/locations/global", c.BaseURL)

	c = &config.Agent{Provider: config.AgentProviderAnthropic, Model: "m", Vertex: &config.AgentVertex{Project: "p", Region: "us-east5"}}
	require.NoError(t, c.Validate())
	assert.Equal(t, "https://us-east5-aiplatform.googleapis.com/v1/projects/p/locations/us-east5", c.BaseURL)

	c = &config.Agent{Provider: config.AgentProviderAnthropic, Model: "m", APIKeyEnv: "K", Vertex: &config.AgentVertex{}}
	err := c.Validate()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "vertex.project is required")
	assert.Contains(t, err.Error(), "drop apiKeyEnv")
}

func TestAuthScheme(t *testing.T) {
	t.Setenv("K9S_TEST_TOKEN", "tok")
	rp := newReplay(t, fixture("anthropic_text.sse"))
	c := &config.Agent{ //nolint:gosec // G101: names a variable or a command, holds no credential
		Provider: config.AgentProviderAnthropic, Model: "m", BaseURL: rp.srv.URL,
		APIKeyEnv: "K9S_TEST_TOKEN", AuthHeader: "Authorization", AuthScheme: "Bearer",
	}
	require.NoError(t, c.Validate())

	_, err := run(t, newProvider(t, c), &simpleReq)
	require.NoError(t, err)
	assert.Equal(t, "Bearer tok", rp.requests()[0].Header.Get("Authorization"))
}

// The output of a key command is used for a while, then fetched again.
func TestKeyCommandRefreshes(t *testing.T) {
	var calls int
	old := runCommand
	runCommand = func(context.Context, []string) ([]byte, error) {
		calls++
		return []byte("k"), nil
	}
	t.Cleanup(func() { runCommand = old })

	ks := &keySource{cfg: &config.Agent{APIKeyCommand: "ant auth print-credentials --access-token"}} //nolint:gosec // G101: names a variable or a command, holds no credential
	_, err := ks.get(t.Context())
	require.NoError(t, err)
	ks.at = time.Now().Add(-keyCommandTTL - time.Second)
	_, err = ks.get(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 2, calls)
}
