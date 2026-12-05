// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package discover finds the model credentials of the environment, so the agent
// panel can start without an agent section in the configuration: API keys of
// Anthropic, OpenAI and Gemini, an ant auth login, and Google application
// default credentials for Claude and Gemini on Vertex AI.
package discover

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/auth/credentials"
	"github.com/derailed/k9s/internal/config"
)

// Candidate IDs.
const (
	Anthropic    = "anthropic"
	OpenAI       = "openai"
	Gemini       = "gemini"
	VertexClaude = "vertex-claude"
	VertexGemini = "vertex-gemini"
)

// DefaultClaudeModel is the model Claude credentials start with.
const DefaultClaudeModel = "claude-opus-5-5"

const (
	geminiBaseURL = "https://generativelanguage.googleapis.com/v1beta/openai"
	antCommand    = "ant auth print-credentials --access-token"
	probeTimeout  = 5 * time.Second

	cloudPlatformScope = "https://www.googleapis.com/auth/cloud-platform"
	vertexModels       = "https://aiplatform.googleapis.com/v1beta1/publishers/google/models"
)

// Candidate is a model the environment has credentials for.
type Candidate struct {
	ID    string
	Label string // Anthropic, OpenAI...
	Via   string // where the credentials come from, never the key itself
	// Config is the agent configuration to use. A blank model is looked up
	// with Resolve.
	Config config.Agent
}

// Title is how a candidate is listed.
func (c *Candidate) Title() string {
	model := c.Config.Model
	if model == "" {
		model = "newest model"
	}

	return fmt.Sprintf("%s · %s (%s)", c.Label, model, c.Via)
}

// Env is what discovery reads. The zero value is not usable: see System.
type Env struct {
	Getenv   func(string) string
	LookPath func(string) (string, error)
	Run      func(ctx context.Context, argv ...string) ([]byte, error)
	Home     string
	// GcloudDir is the gcloud configuration directory.
	GcloudDir string
	HTTP      *http.Client
	// Token signs Vertex requests made during discovery.
	Token func(ctx context.Context) (string, error)
	// VertexModels is where the models Vertex publishes are listed. Tests set it.
	VertexModels string
}

// System is the environment of the process.
func System() *Env {
	home, _ := os.UserHomeDir()
	gdir := os.Getenv("CLOUDSDK_CONFIG")
	if gdir == "" {
		gdir = filepath.Join(home, ".config", "gcloud")
		if appData := os.Getenv("APPDATA"); appData != "" && os.PathSeparator == '\\' {
			gdir = filepath.Join(appData, "gcloud")
		}
	}

	return &Env{
		Getenv:   os.Getenv,
		LookPath: exec.LookPath,
		Run: func(ctx context.Context, argv ...string) ([]byte, error) {
			ctx, cancel := context.WithTimeout(ctx, probeTimeout)
			defer cancel()
			return exec.CommandContext(ctx, argv[0], argv[1:]...).Output()
		},
		Home:      home,
		GcloudDir: gdir,
		HTTP:      &http.Client{Timeout: probeTimeout},
		Token: func(ctx context.Context) (string, error) {
			creds, err := credentials.DetectDefault(&credentials.DetectOptions{Scopes: []string{cloudPlatformScope}})
			if err != nil {
				return "", err
			}
			tok, err := creds.Token(ctx)
			if err != nil {
				return "", err
			}
			return tok.Value, nil
		},
	}
}

func (e *Env) env(names ...string) (name, value string) {
	for _, n := range names {
		if v := strings.TrimSpace(e.Getenv(n)); v != "" {
			return n, v
		}
	}

	return "", ""
}

// Find lists the candidates of the environment, in the order they are offered.
// It reads environment variables and files, and asks ant whether it is signed
// in. It makes no network call.
func Find(ctx context.Context, e *Env) []Candidate {
	var out []Candidate
	if c, ok := e.anthropic(ctx); ok {
		out = append(out, c)
	}
	out = append(out, e.vertex()...)
	if c, ok := e.openai(); ok {
		out = append(out, c)
	}
	if c, ok := e.gemini(); ok {
		out = append(out, c)
	}

	return out
}

func (e *Env) claudeModel() string {
	if _, m := e.env("ANTHROPIC_MODEL"); m != "" {
		return m
	}

	return DefaultClaudeModel
}

func (e *Env) anthropic(ctx context.Context) (Candidate, bool) {
	c := Candidate{ID: Anthropic, Label: "Anthropic"}
	c.Config = config.Agent{Provider: config.AgentProviderAnthropic, Model: e.claudeModel()}
	if _, u := e.env("ANTHROPIC_BASE_URL"); u != "" {
		c.Config.BaseURL = u
	}
	switch {
	case e.Getenv("ANTHROPIC_API_KEY") != "":
		c.Via, c.Config.APIKeyEnv = "ANTHROPIC_API_KEY", "ANTHROPIC_API_KEY"
	case e.Getenv("ANTHROPIC_AUTH_TOKEN") != "":
		c.Via, c.Config.APIKeyEnv = "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_AUTH_TOKEN"
		c.Config.AuthHeader, c.Config.AuthScheme = "Authorization", "Bearer"
	case e.antSignedIn(ctx):
		c.Via, c.Config.APIKeyCommand = "ant auth login", antCommand
		c.Config.AuthHeader, c.Config.AuthScheme = "Authorization", "Bearer"
	default:
		return c, false
	}

	return c, true
}

// antSignedIn tells whether the ant CLI has an active credential.
func (e *Env) antSignedIn(ctx context.Context) bool {
	if _, err := e.LookPath("ant"); err != nil {
		return false
	}
	out, err := e.Run(ctx, "ant", "auth", "status")
	if err != nil {
		return false
	}

	return strings.Contains(string(out), "(active)")
}

func (e *Env) openai() (Candidate, bool) {
	if e.Getenv("OPENAI_API_KEY") == "" {
		return Candidate{}, false
	}
	c := Candidate{ID: OpenAI, Label: "OpenAI", Via: "OPENAI_API_KEY"}
	// Current OpenAI models refuse max_tokens.
	c.Config = config.Agent{ //nolint:gosec // APIKeyEnv holds an env var name, not a credential.
		Provider:       config.AgentProviderOpenAI,
		APIKeyEnv:      "OPENAI_API_KEY",
		MaxTokensParam: "max_completion_tokens",
	}
	if _, u := e.env("OPENAI_BASE_URL"); u != "" {
		c.Config.BaseURL = u
	}
	_, c.Config.Model = e.env("OPENAI_MODEL")

	return c, true
}

func (e *Env) gemini() (Candidate, bool) {
	name, _ := e.env("GEMINI_API_KEY", "GOOGLE_API_KEY")
	if name == "" {
		return Candidate{}, false
	}
	c := Candidate{ID: Gemini, Label: "Gemini", Via: name}
	c.Config = config.Agent{Provider: config.AgentProviderOpenAI, APIKeyEnv: name, BaseURL: geminiBaseURL}
	_, c.Config.Model = e.env("GEMINI_MODEL")

	return c, true
}

// vertex offers Claude and Gemini on Vertex AI when there are application
// default credentials and a project.
func (e *Env) vertex() []Candidate {
	adc := e.adcFile()
	if adc == "" {
		return nil
	}
	project := e.gcpProject(adc)
	if project == "" {
		return nil
	}
	_, region := e.env("CLOUD_ML_REGION", "GOOGLE_CLOUD_LOCATION", "VERTEX_LOCATION")
	if region == "" {
		region = config.VertexGlobal
	}
	via := "gcloud credentials, project " + project
	v := func() *config.AgentVertex { return &config.AgentVertex{Project: project, Region: region} }
	_, gm := e.env("GEMINI_MODEL")

	return []Candidate{
		{
			ID: VertexClaude, Label: "Claude on Vertex AI", Via: via,
			Config: config.Agent{Provider: config.AgentProviderAnthropic, Model: e.claudeModel(), Vertex: v()},
		},
		{
			ID: VertexGemini, Label: "Gemini on Vertex AI", Via: via,
			Config: config.Agent{Provider: config.AgentProviderOpenAI, Model: gm, Vertex: v()},
		},
	}
}

// adcFile is the file of the application default credentials, if there is one.
func (e *Env) adcFile() string {
	if _, f := e.env("GOOGLE_APPLICATION_CREDENTIALS"); f != "" {
		if fileExists(f) {
			return f
		}
		return ""
	}
	f := filepath.Join(e.GcloudDir, "application_default_credentials.json")
	if fileExists(f) {
		return f
	}

	return ""
}

func fileExists(f string) bool {
	st, err := os.Stat(f)
	return err == nil && !st.IsDir()
}

// gcpProject is the project to bill: from the environment, the credentials,
// or the active gcloud configuration.
func (e *Env) gcpProject(adc string) string {
	if _, p := e.env("ANTHROPIC_VERTEX_PROJECT_ID", "GOOGLE_CLOUD_PROJECT", "GCLOUD_PROJECT", "CLOUDSDK_CORE_PROJECT"); p != "" {
		return p
	}
	if raw, err := os.ReadFile(adc); err == nil {
		var f struct {
			QuotaProject string `json:"quota_project_id"`
			Project      string `json:"project_id"`
		}
		if json.Unmarshal(raw, &f) == nil {
			if f.QuotaProject != "" {
				return f.QuotaProject
			}
			if f.Project != "" {
				return f.Project
			}
		}
	}

	return e.gcloudProject()
}

// gcloudProject reads core/project from the active gcloud configuration.
func (e *Env) gcloudProject() string {
	name := "default"
	if raw, err := os.ReadFile(filepath.Join(e.GcloudDir, "active_config")); err == nil {
		if n := strings.TrimSpace(string(raw)); n != "" {
			name = n
		}
	}
	f, err := os.Open(filepath.Join(e.GcloudDir, "configurations", "config_"+name))
	if err != nil {
		return ""
	}
	defer f.Close()

	section := ""
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section = strings.Trim(line, "[]")
			continue
		}
		if k, v, ok := strings.Cut(line, "="); ok && section == "core" && strings.TrimSpace(k) == "project" {
			return strings.TrimSpace(v)
		}
	}

	return ""
}

// ----------------------------------------------------------------- models

// ErrNoModel is returned when no model can be picked for a candidate.
var ErrNoModel = errors.New("no model found")

// Resolve picks a model for a candidate that has none: the newest flagship
// model its endpoint lists. It calls the network, so it must not run on the
// UI goroutine.
func Resolve(ctx context.Context, e *Env, c *Candidate) error {
	if c.Config.Model != "" {
		return nil
	}
	var (
		ids []string
		err error
	)
	switch c.ID {
	case OpenAI:
		ids, err = e.listOpenAI(ctx, c, "https://api.openai.com/v1")
		if err == nil {
			c.Config.Model = pickModel(ids, "gpt-", openAIExcluded)
		}
	case Gemini:
		ids, err = e.listOpenAI(ctx, c, geminiBaseURL)
		if err == nil {
			c.Config.Model = pickGemini(ids)
		}
	case VertexGemini:
		ids, err = e.listVertexGemini(ctx, c)
		if err == nil {
			c.Config.Model = pickGemini(ids)
		}
	}
	if err != nil {
		return fmt.Errorf("listing the models of %s: %w", c.Label, err)
	}
	if c.Config.Model == "" {
		return fmt.Errorf("%w for %s", ErrNoModel, c.Label)
	}

	return nil
}

// listOpenAI lists the models of an OpenAI compatible endpoint.
func (e *Env) listOpenAI(ctx context.Context, c *Candidate, def string) ([]string, error) {
	base := c.Config.BaseURL
	if base == "" {
		base = def
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+"/models", http.NoBody)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+e.Getenv(c.Config.APIKeyEnv))
	var body struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := e.getJSON(req, &body); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(body.Data))
	for _, m := range body.Data {
		ids = append(ids, strings.TrimPrefix(m.ID, "models/"))
	}

	return ids, nil
}

// listVertexGemini lists the Gemini models Vertex publishes.
func (e *Env) listVertexGemini(ctx context.Context, c *Candidate) ([]string, error) {
	if e.Token == nil {
		return nil, errors.New("no Google credentials")
	}
	tok, err := e.Token(ctx)
	if err != nil {
		return nil, err
	}
	u := e.VertexModels
	if u == "" {
		u = vertexModels
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u+"?pageSize=200", http.NoBody)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	if v := c.Config.Vertex; v != nil && v.Project != "" {
		// User credentials need a project to bill the call to.
		req.Header.Set("X-Goog-User-Project", v.Project)
	}
	var body struct {
		Models []struct {
			Name string `json:"name"`
		} `json:"publisherModels"`
	}
	if err := e.getJSON(req, &body); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(body.Models))
	for _, m := range body.Models {
		ids = append(ids, m.Name[strings.LastIndexByte(m.Name, '/')+1:])
	}

	return ids, nil
}

func (e *Env) getJSON(req *http.Request, v any) error {
	resp, err := e.HTTP.Do(req)
	if err != nil {
		return errors.New("the endpoint did not answer")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		// OpenAI, Gemini and Google APIs explain a refusal in error.message.
		var e struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&e) == nil && e.Error.Message != "" {
			return fmt.Errorf("the endpoint answered %s: %s", resp.Status, e.Error.Message)
		}
		return fmt.Errorf("the endpoint answered %s", resp.Status)
	}

	return json.NewDecoder(resp.Body).Decode(v)
}

var (
	versionRX      = regexp.MustCompile(`\d+(?:\.\d+)*`)
	openAIExcluded = []string{"mini", "nano", "audio", "realtime", "search", "transcribe", "tts", "image", "embedding", "instruct", "oss", "codex", "chat-latest"}
	geminiExcluded = []string{"vision", "tts", "image", "embedding", "live", "audio", "lite", "aqa", "learnlm", "robotics", "computer-use"}
)

// pickGemini prefers the newest pro model, then the newest flash model.
func pickGemini(ids []string) string {
	var pro, flash []string
	for _, id := range ids {
		switch {
		case strings.Contains(id, "-pro"):
			pro = append(pro, id)
		case strings.Contains(id, "-flash"):
			flash = append(flash, id)
		}
	}
	if m := pickModel(pro, "gemini-", geminiExcluded); m != "" {
		return m
	}

	return pickModel(flash, "gemini-", geminiExcluded)
}

// pickModel picks, among the ids that start with prefix and contain none of
// excluded, the one with the highest version. A stable id wins over a preview
// of the same version.
func pickModel(ids []string, prefix string, excluded []string) string {
	var best string
	var bestV []int
	for _, id := range ids {
		if !strings.HasPrefix(id, prefix) || slices.ContainsFunc(excluded, func(x string) bool { return strings.Contains(id, x) }) {
			continue
		}
		v := version(strings.TrimPrefix(id, prefix))
		if v == nil {
			continue
		}
		switch c := slices.Compare(v, bestV); {
		case best == "", c > 0:
			best, bestV = id, v
		case c == 0 && unstable(best) && !unstable(id):
			best = id
		case c == 0 && unstable(best) == unstable(id) && len(id) < len(best):
			best = id
		}
	}

	return best
}

func unstable(id string) bool {
	return strings.Contains(id, "preview") || strings.Contains(id, "exp")
}

func version(s string) []int {
	m := versionRX.FindString(s)
	if m == "" {
		return nil
	}
	var v []int
	for _, p := range strings.Split(m, ".") {
		n, err := strconv.Atoi(p)
		if err != nil {
			return nil
		}
		v = append(v, n)
	}

	return v
}
