// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package discover

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/derailed/k9s/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fakeEnv(t *testing.T, vars map[string]string, antStatus string) *Env {
	t.Helper()
	dir := t.TempDir()
	return &Env{
		Getenv: func(k string) string { return vars[k] },
		LookPath: func(string) (string, error) {
			if antStatus == "" {
				return "", errors.New("not found")
			}
			return "/usr/local/bin/ant", nil
		},
		Run: func(context.Context, ...string) ([]byte, error) {
			return []byte(antStatus), nil
		},
		Home:      dir,
		GcloudDir: filepath.Join(dir, "gcloud"),
		HTTP:      http.DefaultClient,
	}
}

func ids(cc []Candidate) []string {
	out := make([]string, 0, len(cc))
	for i := range cc {
		out = append(out, cc[i].ID)
	}
	return out
}

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
}

func TestFindNothing(t *testing.T) {
	assert.Empty(t, Find(context.Background(), fakeEnv(t, nil, "")))
}

func TestFindKeys(t *testing.T) {
	e := fakeEnv(t, map[string]string{
		"ANTHROPIC_API_KEY": "a",
		"OPENAI_API_KEY":    "o",
		"OPENAI_MODEL":      "gpt-x",
		"GOOGLE_API_KEY":    "g",
	}, "")
	cc := Find(context.Background(), e)
	require.Equal(t, []string{Anthropic, OpenAI, Gemini}, ids(cc))

	assert.Equal(t, config.Agent{Provider: config.AgentProviderAnthropic, Model: DefaultClaudeModel, APIKeyEnv: "ANTHROPIC_API_KEY"}, cc[0].Config) //nolint:gosec // G101: names a variable or a command, holds no credential
	assert.Equal(t, "gpt-x", cc[1].Config.Model)
	assert.Equal(t, "GOOGLE_API_KEY", cc[2].Config.APIKeyEnv)
	assert.Equal(t, geminiBaseURL, cc[2].Config.BaseURL)
	assert.Empty(t, cc[2].Config.Model)
	assert.Contains(t, cc[2].Title(), "newest model")
	for _, c := range cc {
		assert.NotContains(t, c.Title(), "\"a\"", "a title never shows a key")
	}
}

func TestFindAnthropicAuthToken(t *testing.T) {
	e := fakeEnv(t, map[string]string{"ANTHROPIC_AUTH_TOKEN": "t", "ANTHROPIC_BASE_URL": "https://gw", "ANTHROPIC_MODEL": "claude-x"}, "")
	cc := Find(context.Background(), e)
	require.Len(t, cc, 1)
	c := cc[0].Config
	assert.Equal(t, "ANTHROPIC_AUTH_TOKEN", c.APIKeyEnv)
	assert.Equal(t, "Authorization", c.AuthHeader)
	assert.Equal(t, "Bearer", c.AuthScheme)
	assert.Equal(t, "https://gw", c.BaseURL)
	assert.Equal(t, "claude-x", c.Model)
}

func TestFindAnt(t *testing.T) {
	cc := Find(context.Background(), fakeEnv(t, nil, "profile default (active)\n"))
	require.Len(t, cc, 1)
	assert.Equal(t, antCommand, cc[0].Config.APIKeyCommand)
	assert.Equal(t, "Bearer", cc[0].Config.AuthScheme)

	assert.Empty(t, Find(context.Background(), fakeEnv(t, nil, "not signed in\n")))
}

func TestFindVertex(t *testing.T) {
	uu := map[string]struct {
		vars    map[string]string
		adc     string
		gcloud  map[string]string
		project string
		region  string
	}{
		"no-credentials": {
			vars: map[string]string{"GOOGLE_CLOUD_PROJECT": "p"},
		},
		"env-project": {
			vars:    map[string]string{"GOOGLE_CLOUD_PROJECT": "p", "CLOUD_ML_REGION": "us-east5"},
			adc:     `{"type":"authorized_user","quota_project_id":"q"}`,
			project: "p",
			region:  "us-east5",
		},
		"quota-project": {
			adc:     `{"type":"authorized_user","quota_project_id":"q"}`,
			project: "q",
			region:  config.VertexGlobal,
		},
		"active-config": {
			adc: `{"type":"authorized_user"}`,
			gcloud: map[string]string{
				"active_config":              "work\n",
				"configurations/config_work": "[compute]\nproject = nope\n[core]\naccount = me\nproject = from-gcloud\n",
			},
			project: "from-gcloud",
			region:  config.VertexGlobal,
		},
		"no-project": {
			adc: `{"type":"authorized_user"}`,
		},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			e := fakeEnv(t, u.vars, "")
			if u.adc != "" {
				writeFile(t, filepath.Join(e.GcloudDir, "application_default_credentials.json"), u.adc)
			}
			for f, body := range u.gcloud {
				writeFile(t, filepath.Join(e.GcloudDir, f), body)
			}
			cc := Find(context.Background(), e)
			if u.project == "" {
				assert.Empty(t, cc)
				return
			}
			require.Equal(t, []string{VertexClaude, VertexGemini}, ids(cc))
			for _, c := range cc {
				require.NotNil(t, c.Config.Vertex)
				assert.Equal(t, u.project, c.Config.Vertex.Project)
				assert.Equal(t, u.region, c.Config.Vertex.Region)
				assert.Empty(t, c.Config.APIKeyEnv)
			}
			assert.Equal(t, DefaultClaudeModel, cc[0].Config.Model)
			assert.Equal(t, config.AgentProviderOpenAI, cc[1].Config.Provider)
		})
	}
}

func TestFindVertexExplicitCredentialsFile(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, "sa.json")
	writeFile(t, f, `{"type":"service_account","project_id":"sa-project"}`)
	cc := Find(context.Background(), fakeEnv(t, map[string]string{"GOOGLE_APPLICATION_CREDENTIALS": f}, ""))
	require.Len(t, cc, 2)
	assert.Equal(t, "sa-project", cc[0].Config.Vertex.Project)

	missing := fakeEnv(t, map[string]string{"GOOGLE_APPLICATION_CREDENTIALS": filepath.Join(dir, "gone.json"), "GOOGLE_CLOUD_PROJECT": "p"}, "")
	writeFile(t, filepath.Join(missing.GcloudDir, "application_default_credentials.json"), `{}`)
	assert.Empty(t, Find(context.Background(), missing), "a named file that is missing is not replaced by the default one")
}

func TestFoundConfigsValidate(t *testing.T) {
	e := fakeEnv(t, map[string]string{
		"ANTHROPIC_API_KEY": "a", "OPENAI_API_KEY": "o", "GEMINI_API_KEY": "g", "GOOGLE_CLOUD_PROJECT": "p",
	}, "")
	writeFile(t, filepath.Join(e.GcloudDir, "application_default_credentials.json"), `{}`)
	for _, c := range Find(context.Background(), e) {
		cfg := c.Config
		if cfg.Model == "" {
			cfg.Model = "m"
		}
		assert.NoError(t, cfg.Validate(), c.ID)
	}
}

func TestPickModel(t *testing.T) {
	uu := map[string]struct {
		ids  []string
		want string
	}{
		"openai": {
			ids:  []string{"gpt-4o", "gpt-5", "gpt-5-2025-08-07", "gpt-5.5-mini", "gpt-5.5", "gpt-5.5-2026-03-01", "gpt-image-2", "o3", "text-embedding-3-large"},
			want: "gpt-5.5",
		},
		"none": {
			ids: []string{"o3", "dall-e-3"},
		},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, pickModel(u.ids, "gpt-", openAIExcluded))
		})
	}
}

func TestPickGemini(t *testing.T) {
	uu := map[string]struct {
		ids  []string
		want string
	}{
		"pro-stable-over-preview": {
			ids:  []string{"gemini-2.5-pro", "gemini-3-pro-preview", "gemini-3-pro", "gemini-3-flash", "gemini-3-pro-image"},
			want: "gemini-3-pro",
		},
		"newest-preview": {
			ids:  []string{"gemini-2.5-pro", "gemini-3-pro-preview"},
			want: "gemini-3-pro-preview",
		},
		"flash-only": {
			ids:  []string{"gemini-2.0-flash", "gemini-2.5-flash", "gemini-2.5-flash-lite", "gemini-embedding-001"},
			want: "gemini-2.5-flash",
		},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, pickGemini(u.ids))
		})
	}
}

func TestResolve(t *testing.T) {
	var auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		if r.URL.Path != "/v1/models" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"data":[{"id":"models/gemini-2.5-pro"},{"id":"models/gemini-3-pro"},{"id":"models/gemini-3-flash"}]}`))
	}))
	defer srv.Close()

	e := fakeEnv(t, map[string]string{"GEMINI_API_KEY": "secret"}, "")
	c := Candidate{ID: Gemini, Label: "Gemini", Config: config.Agent{Provider: config.AgentProviderOpenAI, APIKeyEnv: "GEMINI_API_KEY", BaseURL: srv.URL + "/v1/"}} //nolint:gosec // G101: names a variable or a command, holds no credential
	require.NoError(t, Resolve(context.Background(), e, &c))
	assert.Equal(t, "gemini-3-pro", c.Config.Model)
	assert.Equal(t, "Bearer secret", auth)

	set := Candidate{ID: Gemini, Config: config.Agent{Model: "kept"}}
	require.NoError(t, Resolve(context.Background(), e, &set))
	assert.Equal(t, "kept", set.Config.Model)

	bad := Candidate{ID: OpenAI, Label: "OpenAI", Config: config.Agent{APIKeyEnv: "OPENAI_API_KEY", BaseURL: srv.URL + "/nope"}} //nolint:gosec // G101: names a variable or a command, holds no credential
	err := Resolve(context.Background(), e, &bad)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "404")
	assert.NotContains(t, err.Error(), "secret")

	empty := Candidate{ID: OpenAI, Label: "OpenAI", Config: config.Agent{APIKeyEnv: "OPENAI_API_KEY", BaseURL: srv.URL + "/v1"}} //nolint:gosec // G101: names a variable or a command, holds no credential
	require.ErrorIs(t, Resolve(context.Background(), e, &empty), ErrNoModel)
}

func TestResolveVertexWithoutToken(t *testing.T) {
	e := fakeEnv(t, nil, "")
	c := Candidate{ID: VertexGemini, Label: "Gemini on Vertex AI"}
	require.Error(t, Resolve(context.Background(), e, &c))
}

func TestResolveVertexGemini(t *testing.T) {
	var auth, project string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth, project = r.Header.Get("Authorization"), r.Header.Get("X-Goog-User-Project")
		if project == "off" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"code":403,"message":"the API is disabled in project off"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"publisherModels":[{"name":"publishers/google/models/gemini-2.5-pro"},{"name":"publishers/google/models/gemini-3-pro"},{"name":"publishers/google/models/imagen-4"}]}`))
	}))
	defer srv.Close()

	e := fakeEnv(t, nil, "")
	e.VertexModels = srv.URL
	e.Token = func(context.Context) (string, error) { return "tok", nil }
	c := Candidate{ID: VertexGemini, Label: "Gemini on Vertex AI", Config: config.Agent{Vertex: &config.AgentVertex{Project: "p"}}}
	require.NoError(t, Resolve(context.Background(), e, &c))
	assert.Equal(t, "gemini-3-pro", c.Config.Model)
	assert.Equal(t, "Bearer tok", auth)
	assert.Equal(t, "p", project)

	off := Candidate{ID: VertexGemini, Label: "Gemini on Vertex AI", Config: config.Agent{Vertex: &config.AgentVertex{Project: "off"}}}
	err := Resolve(context.Background(), e, &off)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the API is disabled in project off")
}

func TestFindOpenAIUsesMaxCompletionTokens(t *testing.T) {
	cc := Find(context.Background(), fakeEnv(t, map[string]string{"OPENAI_API_KEY": "o"}, ""))
	require.Len(t, cc, 1)
	assert.Equal(t, "max_completion_tokens", cc[0].Config.MaxTokensParam)
}
