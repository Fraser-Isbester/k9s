// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/slogs"
)

// Wire protocols an agent provider can speak.
const (
	AgentProviderOpenAI    = "openai"
	AgentProviderAnthropic = "anthropic"
)

// Agent defaults.
const (
	// DefaultAgentMaxTokens leaves room for thinking, which counts as output.
	DefaultAgentMaxTokens      = 32000
	DefaultAgentMaxSteps       = 16
	DefaultAgentContextBudget  = 60000
	DefaultAgentRequestTimeout = 120 * time.Second
	DefaultAgentMaxResultBytes = 32768
	DefaultMCPServerTimeout    = 30 * time.Second

	agentAuditFile      = "agent-audit.log"
	minAgentResultBytes = 4096
	maxAgentResultBytes = 1 << 20
	maxAgentSteps       = 64
	minContextBudget    = 4000
)

var (
	mcpServerNameRX = regexp.MustCompile(`^[a-z0-9-]{1,24}$`)
	envNameRX       = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

	// reservedHeaders carry credentials: they belong to apiKeyEnv or apiKeyCommand.
	reservedHeaders = []string{"authorization", "x-api-key", "api-key"}
)

// Agent configures the language model behind the agent panel.
// Credentials are never stored here: use APIKeyEnv or APIKeyCommand.
type Agent struct {
	// Provider is the wire protocol: openai (Chat Completions API) or anthropic (Messages API).
	Provider string `json:"provider" yaml:"provider"`
	Model    string `json:"model" yaml:"model"`
	BaseURL  string `json:"baseURL,omitempty" yaml:"baseURL,omitempty"`
	// APIKeyEnv names the environment variable holding the key.
	APIKeyEnv string `json:"apiKeyEnv,omitempty" yaml:"apiKeyEnv,omitempty"`
	// APIKeyCommand is run without a shell and prints the key on stdout.
	APIKeyCommand string `json:"apiKeyCommand,omitempty" yaml:"apiKeyCommand,omitempty"`
	AuthHeader    string `json:"authHeader,omitempty" yaml:"authHeader,omitempty"`
	// AuthScheme prefixes the key in the auth header, e.g. Bearer.
	AuthScheme string `json:"authScheme,omitempty" yaml:"authScheme,omitempty"`
	// Vertex sends the requests to Google Vertex AI, signed with the
	// application default credentials: no key is needed.
	Vertex      *AgentVertex      `json:"vertex,omitempty" yaml:"vertex,omitempty"`
	Headers     map[string]string `json:"headers,omitempty" yaml:"headers,omitempty"`
	QueryParams map[string]string `json:"queryParams,omitempty" yaml:"queryParams,omitempty"`
	// MaxTokensParam is the openai request field carrying the output limit:
	// max_tokens or max_completion_tokens.
	MaxTokensParam string      `json:"maxTokensParam,omitempty" yaml:"maxTokensParam,omitempty"`
	MaxTokens      int         `json:"maxTokens,omitempty" yaml:"maxTokens,omitempty"`
	MaxSteps       int         `json:"maxSteps,omitempty" yaml:"maxSteps,omitempty"`
	ContextBudget  int         `json:"contextBudget,omitempty" yaml:"contextBudget,omitempty"`
	RequestTimeout string      `json:"requestTimeout,omitempty" yaml:"requestTimeout,omitempty"`
	SystemPrompt   string      `json:"systemPrompt,omitempty" yaml:"systemPrompt,omitempty"`
	Writes         *bool       `json:"writes,omitempty" yaml:"writes,omitempty"`
	RevealSecrets  bool        `json:"revealSecrets,omitempty" yaml:"revealSecrets,omitempty"`
	MaxResultBytes int         `json:"maxResultBytes,omitempty" yaml:"maxResultBytes,omitempty"`
	AuditLog       string      `json:"auditLog,omitempty" yaml:"auditLog,omitempty"`
	MCPServers     []MCPServer `json:"mcpServers,omitempty" yaml:"mcpServers,omitempty"`
}

// AgentVertex is where on Vertex AI the model runs.
type AgentVertex struct {
	Project string `json:"project" yaml:"project"`
	// Region is a Vertex location; global by default.
	Region string `json:"region,omitempty" yaml:"region,omitempty"`
}

// VertexGlobal is the location that routes to any region.
const VertexGlobal = "global"

// BaseURL is the Vertex endpoint of the project and region.
func (v *AgentVertex) BaseURL() string {
	host := "aiplatform.googleapis.com"
	if v.Region != VertexGlobal {
		host = v.Region + "-" + host
	}

	return fmt.Sprintf("https://%s/v1/projects/%s/locations/%s", host, url.PathEscape(v.Project), url.PathEscape(v.Region))
}

// MCPServer is an external tool server started as a subprocess.
type MCPServer struct {
	Name    string            `json:"name" yaml:"name"`
	Command string            `json:"command" yaml:"command"`
	Args    []string          `json:"args,omitempty" yaml:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
	PassEnv []string          `json:"passEnv,omitempty" yaml:"passEnv,omitempty"`
	// Confirm is always (default) or writes.
	Confirm  string `json:"confirm,omitempty" yaml:"confirm,omitempty"`
	Timeout  string `json:"timeout,omitempty" yaml:"timeout,omitempty"`
	Disabled bool   `json:"disabled,omitempty" yaml:"disabled,omitempty"`
}

// Validate checks the configuration and fills in defaults.
func (a *Agent) Validate() error {
	var errs []error

	switch a.Provider {
	case AgentProviderOpenAI, AgentProviderAnthropic:
	default:
		errs = append(errs, fmt.Errorf("agent: provider must be %q or %q, got %q", AgentProviderOpenAI, AgentProviderAnthropic, a.Provider))
	}
	if strings.TrimSpace(a.Model) == "" {
		errs = append(errs, errors.New("agent: model is required"))
	}
	errs = append(errs, a.validateAuth()...)
	errs = append(errs, a.validateEndpoint()...)
	errs = append(errs, a.validateLimits()...)
	for _, k := range slices.Sorted(maps.Keys(a.Headers)) {
		if slices.Contains(reservedHeaders, strings.ToLower(k)) {
			errs = append(errs, fmt.Errorf("agent: header %q carries a credential: keys go in apiKeyEnv or apiKeyCommand", k))
		}
	}
	errs = append(errs, a.validateServers()...)

	if a.AuditLog == "" {
		a.AuditLog = filepath.Join(filepath.Dir(AppLogFile), agentAuditFile)
	}

	return errors.Join(errs...)
}

func (a *Agent) validateAuth() []error {
	var errs []error
	if a.APIKeyEnv != "" && a.APIKeyCommand != "" {
		errs = append(errs, errors.New("agent: apiKeyEnv and apiKeyCommand are mutually exclusive"))
	}
	// A pasted key is not a valid variable name, and must not be echoed back.
	if a.APIKeyEnv != "" && !envNameRX.MatchString(a.APIKeyEnv) {
		errs = append(errs, errors.New("agent: apiKeyEnv must be the name of an environment variable, not a key"))
	}
	if a.Vertex != nil {
		if strings.TrimSpace(a.Vertex.Project) == "" {
			errs = append(errs, errors.New("agent: vertex.project is required"))
		}
		if a.Vertex.Region == "" {
			a.Vertex.Region = VertexGlobal
		}
		if a.APIKeyEnv != "" || a.APIKeyCommand != "" || a.AuthHeader != "" {
			errs = append(errs, errors.New("agent: vertex signs requests with the application default credentials: drop apiKeyEnv, apiKeyCommand and authHeader"))
		}
		if a.BaseURL == "" && a.Vertex.Project != "" {
			a.BaseURL = a.Vertex.BaseURL()
		}
	}

	return errs
}

func (a *Agent) validateEndpoint() []error {
	var errs []error
	if a.BaseURL == "" {
		switch a.Provider {
		case AgentProviderAnthropic:
			a.BaseURL = "https://api.anthropic.com"
		case AgentProviderOpenAI:
			a.BaseURL = "https://api.openai.com/v1"
		}
	}
	if a.BaseURL != "" {
		u, err := url.Parse(a.BaseURL)
		switch {
		case err != nil || u.Host == "":
			errs = append(errs, errors.New("agent: baseURL is not a valid URL"))
		case u.Scheme != "http" && u.Scheme != "https":
			errs = append(errs, fmt.Errorf("agent: baseURL scheme must be http or https, got %q", u.Scheme))
		case u.Scheme == "http" && !isLoopback(u.Hostname()):
			slog.Warn("Agent endpoint is plain http on a non-loopback host: results travel unencrypted",
				slogs.Address, u.Host,
			)
		}
	}
	if a.MaxTokensParam != "" && a.MaxTokensParam != "max_tokens" && a.MaxTokensParam != "max_completion_tokens" {
		errs = append(errs, fmt.Errorf("agent: maxTokensParam must be max_tokens or max_completion_tokens, got %q", a.MaxTokensParam))
	}

	return errs
}

func (a *Agent) validateLimits() []error {
	var errs []error
	if a.MaxTokens <= 0 {
		a.MaxTokens = DefaultAgentMaxTokens
	}
	if a.MaxSteps == 0 {
		a.MaxSteps = DefaultAgentMaxSteps
	}
	if a.MaxSteps < 1 || a.MaxSteps > maxAgentSteps {
		errs = append(errs, fmt.Errorf("agent: maxSteps must be between 1 and %d, got %d", maxAgentSteps, a.MaxSteps))
	}
	if a.ContextBudget == 0 {
		a.ContextBudget = DefaultAgentContextBudget
	}
	if a.ContextBudget < minContextBudget {
		errs = append(errs, fmt.Errorf("agent: contextBudget must be at least %d, got %d", minContextBudget, a.ContextBudget))
	}
	if a.MaxResultBytes == 0 {
		a.MaxResultBytes = DefaultAgentMaxResultBytes
	}
	if a.MaxResultBytes < minAgentResultBytes || a.MaxResultBytes > maxAgentResultBytes {
		errs = append(errs, fmt.Errorf("agent: maxResultBytes must be between %d and %d, got %d", minAgentResultBytes, maxAgentResultBytes, a.MaxResultBytes))
	}
	if a.RequestTimeout == "" {
		a.RequestTimeout = DefaultAgentRequestTimeout.String()
	}
	if d, err := time.ParseDuration(a.RequestTimeout); err != nil || d <= 0 {
		errs = append(errs, fmt.Errorf("agent: requestTimeout must be a positive duration, got %q", a.RequestTimeout))
	}

	return errs
}

func (a *Agent) validateServers() []error {
	var errs []error
	seen := make(map[string]struct{}, len(a.MCPServers))
	for i := range a.MCPServers {
		s := &a.MCPServers[i]
		if !mcpServerNameRX.MatchString(s.Name) {
			errs = append(errs, fmt.Errorf("agent: mcp server name %q must match %s", s.Name, mcpServerNameRX))
		}
		if _, ok := seen[s.Name]; ok {
			errs = append(errs, fmt.Errorf("agent: mcp server %q is defined twice", s.Name))
		}
		seen[s.Name] = struct{}{}
		if strings.TrimSpace(s.Command) == "" {
			errs = append(errs, fmt.Errorf("agent: mcp server %q has no command", s.Name))
		}
		switch s.Confirm {
		case "":
			s.Confirm = "always"
		case "always", "writes":
		default:
			errs = append(errs, fmt.Errorf("agent: mcp server %q confirm must be always or writes, got %q", s.Name, s.Confirm))
		}
		if s.Timeout != "" {
			if d, err := time.ParseDuration(s.Timeout); err != nil || d <= 0 {
				errs = append(errs, fmt.Errorf("agent: mcp server %q timeout must be a positive duration, got %q", s.Name, s.Timeout))
			}
		}
	}

	return errs
}

func isLoopback(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)

	return ip != nil && ip.IsLoopback()
}

// WritesEnabled reports whether the agent may propose changes. Writes are on unless disabled.
func (a *Agent) WritesEnabled() bool {
	return a.Writes == nil || *a.Writes
}

// Timeout returns the idle timeout of a model request.
func (a *Agent) Timeout() time.Duration {
	if d, err := time.ParseDuration(a.RequestTimeout); err == nil && d > 0 {
		return d
	}

	return DefaultAgentRequestTimeout
}

// CallTimeout returns how long the server may take to answer a request.
func (s *MCPServer) CallTimeout() time.Duration {
	if d, err := time.ParseDuration(s.Timeout); err == nil && d > 0 {
		return d
	}

	return DefaultMCPServerTimeout
}

// AgentConfig returns a copy of the agent settings, or nil when none are set.
// Use AgentError to learn whether they are usable.
func (k *K9s) AgentConfig() *Agent {
	k.mx.RLock()
	defer k.mx.RUnlock()

	if k.Agent == nil {
		return nil
	}
	c := *k.Agent
	c.Headers = maps.Clone(k.Agent.Headers)
	c.QueryParams = maps.Clone(k.Agent.QueryParams)
	c.MCPServers = slices.Clone(k.Agent.MCPServers)
	for i := range c.MCPServers {
		c.MCPServers[i].Args = slices.Clone(c.MCPServers[i].Args)
		c.MCPServers[i].Env = maps.Clone(c.MCPServers[i].Env)
		c.MCPServers[i].PassEnv = slices.Clone(c.MCPServers[i].PassEnv)
	}
	if k.Agent.Writes != nil {
		w := *k.Agent.Writes
		c.Writes = &w
	}

	return &c
}

// AgentError returns why the agent settings are unusable, as found by the last Validate.
func (k *K9s) AgentError() error {
	k.mx.RLock()
	defer k.mx.RUnlock()

	return k.agentErr
}

func (k *K9s) validateAgent() {
	k.mx.Lock()
	defer k.mx.Unlock()

	k.agentErr = nil
	if k.Agent == nil {
		return
	}
	if err := k.Agent.Validate(); err != nil {
		slog.Error("Invalid agent configuration", slogs.Error, err)
		k.agentErr = err
	}
}
