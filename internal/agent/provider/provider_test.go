// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package provider

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func init() {
	retryBase = time.Millisecond
}

// replay is a model endpoint that answers every request with canned bodies.
type replay struct {
	t    *testing.T
	srv  *httptest.Server
	mx   sync.Mutex
	reqs []recorded
	// answer picks the response of the n-th request, counted from zero.
	answer func(n int, w http.ResponseWriter, r *http.Request)
}

type recorded struct {
	Path   string
	Query  string
	Header http.Header
	Body   []byte
}

func newReplay(t *testing.T, answer func(n int, w http.ResponseWriter, r *http.Request)) *replay {
	t.Helper()

	rp := &replay{t: t, answer: answer}
	rp.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		rp.mx.Lock()
		n := len(rp.reqs)
		rp.reqs = append(rp.reqs, recorded{Path: r.URL.Path, Query: r.URL.RawQuery, Header: r.Header.Clone(), Body: body})
		rp.mx.Unlock()
		rp.answer(n, w, r)
	}))
	t.Cleanup(rp.srv.Close)

	return rp
}

func (rp *replay) requests() []recorded {
	rp.mx.Lock()
	defer rp.mx.Unlock()

	return append([]recorded(nil), rp.reqs...)
}

// fixture answers with a file of testdata as a server-sent event stream.
func fixture(name string) func(int, http.ResponseWriter, *http.Request) {
	return func(_ int, w http.ResponseWriter, _ *http.Request) {
		raw, err := os.ReadFile(filepath.Join("testdata", name))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write(raw)
	}
}

func cfgFor(t *testing.T, kind, url string) *config.Agent {
	t.Helper()

	c := &config.Agent{Provider: kind, Model: "test-model", BaseURL: url}
	require.NoError(t, c.Validate())

	return c
}

func newProvider(t *testing.T, c *config.Agent) agent.Provider {
	t.Helper()

	p, err := New(c, nil)
	require.NoError(t, err)

	return p
}

var simpleReq = agent.Request{
	System:    "sys",
	MaxTokens: 100,
	Messages:  []agent.Message{{Role: agent.RoleUser, Blocks: []agent.Block{{Kind: agent.BlockText, Text: "hi"}}}},
}

// collect reads a stream to its end.
func collect(t *testing.T, s agent.Stream) (evs []agent.StreamEvent, err error) {
	t.Helper()

	defer func() { _ = s.Close() }()
	for {
		ev, err := s.Recv()
		if errors.Is(err, io.EOF) {
			return evs, nil
		}
		if err != nil {
			return evs, err
		}
		evs = append(evs, ev)
	}
}

func run(t *testing.T, p agent.Provider, r *agent.Request) ([]agent.StreamEvent, error) {
	t.Helper()

	s, err := p.Stream(t.Context(), *r)
	if err != nil {
		return nil, err
	}

	return collect(t, s)
}

func last(evs []agent.StreamEvent) agent.StreamEvent { return evs[len(evs)-1] }

func texts(evs []agent.StreamEvent) string {
	var sb strings.Builder
	for i := range evs {
		if evs[i].Kind == agent.StreamText {
			sb.WriteString(evs[i].Text)
		}
	}

	return sb.String()
}

func TestNewRejects(t *testing.T) {
	_, err := New(nil, nil)
	require.Error(t, err)
	_, err = New(&config.Agent{Provider: "nope", BaseURL: "http://x"}, nil)
	require.Error(t, err)
	_, err = New(&config.Agent{Provider: "openai", BaseURL: "::"}, nil)
	require.Error(t, err)
}

func TestHTTPErrors(t *testing.T) {
	uu := map[string]struct {
		status  int
		body    string
		header  map[string]string
		retries bool
		typ     string
		msg     string
		after   time.Duration
	}{
		"bad request is not retried": {
			status: 400, body: `{"type":"error","error":{"type":"invalid_request_error","message":"bad model"}}`,
			typ: "invalid_request_error", msg: "bad model",
		},
		"throttled": {
			status: 429, body: `{"error":{"type":"rate_limit_error","message":"slow down"}}`,
			header: map[string]string{"Retry-After": "0"}, retries: true, typ: "rate_limit_error", msg: "slow down",
		},
		"overloaded": {
			status: 529, body: `{"error":{"type":"overloaded_error","message":"busy"}}`,
			retries: true, typ: "overloaded_error", msg: "busy",
		},
		"server error, plain body": {
			status: 502, body: "bad gateway", retries: true, typ: "bad_gateway", msg: "bad gateway",
		},
		"retry after is reported": {
			status: 429, body: `{"error":{"message":"wait"}}`, header: map[string]string{"Retry-After": "0.002"},
			retries: true, typ: "too_many_requests", msg: "wait", after: 2 * time.Millisecond,
		},
	}
	for name, u := range uu {
		for _, kind := range []string{config.AgentProviderAnthropic, config.AgentProviderOpenAI} {
			t.Run(name+"/"+kind, func(t *testing.T) {
				rp := newReplay(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
					for k, v := range u.header {
						w.Header().Set(k, v)
					}
					w.WriteHeader(u.status)
					_, _ = w.Write([]byte(u.body))
				})
				_, err := run(t, newProvider(t, cfgFor(t, kind, rp.srv.URL)), &simpleReq)

				var pe *agent.ProviderError
				require.ErrorAs(t, err, &pe)
				assert.Equal(t, u.status, pe.Status)
				assert.Equal(t, u.typ, pe.Type)
				assert.Equal(t, u.msg, pe.Message)
				assert.Equal(t, u.after, pe.RetryAfter)
				if u.retries {
					assert.Len(t, rp.requests(), maxRetries+1)
				} else {
					assert.Len(t, rp.requests(), 1)
				}
			})
		}
	}
}

func TestRetrySucceeds(t *testing.T) {
	rp := newReplay(t, func(n int, w http.ResponseWriter, r *http.Request) {
		if n < 2 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"type":"rate_limit_error","message":"x"}}`))
			return
		}
		fixture("anthropic_text.sse")(n, w, r)
	})
	evs, err := run(t, newProvider(t, cfgFor(t, config.AgentProviderAnthropic, rp.srv.URL)), &simpleReq)
	require.NoError(t, err)
	assert.Equal(t, "Hello, world", texts(evs))
	assert.Len(t, rp.requests(), 3)
}

func TestRetryAfterIsCapped(t *testing.T) {
	old := maxRetryAfter
	maxRetryAfter = 5 * time.Millisecond
	t.Cleanup(func() { maxRetryAfter = old })

	var n atomic.Int32
	rp := newReplay(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			w.Header().Set("Retry-After", "3600")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fixture("openai_text.sse")(0, w, r)
	})
	start := time.Now()
	_, err := run(t, newProvider(t, cfgFor(t, config.AgentProviderOpenAI, rp.srv.URL)), &simpleReq)
	require.NoError(t, err)
	assert.Less(t, time.Since(start), 5*time.Second)
}

func TestKeyNeverInErrors(t *testing.T) {
	t.Setenv("MODEL_KEY", "sk-secret-value")
	rp := newReplay(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"type":"authentication_error","message":"invalid key sk-secret-value"}}`))
	})
	c := cfgFor(t, config.AgentProviderOpenAI, rp.srv.URL)
	c.APIKeyEnv = "MODEL_KEY"
	_, err := run(t, newProvider(t, c), &simpleReq)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "sk-secret-value")
	assert.Equal(t, "Bearer sk-secret-value", rp.requests()[0].Header.Get("Authorization"))

	t.Run("transport errors do not carry the url", func(t *testing.T) {
		c := cfgFor(t, config.AgentProviderOpenAI, "http://127.0.0.1:1")
		c.QueryParams = map[string]string{"api-key": "sk-in-query"}
		_, err := run(t, newProvider(t, c), &simpleReq)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "sk-in-query")
		assert.Contains(t, err.Error(), "127.0.0.1:1")
	})
}

func TestKeyResolution(t *testing.T) {
	uu := map[string]struct {
		env, cmd string
		setEnv   string
		run      func(context.Context, []string) ([]byte, error)
		key      string
		err      string
	}{
		"none":        {key: ""},
		"env":         {env: "K_ENV", setEnv: " from-env \n", key: "from-env"},
		"env missing": {env: "K_ENV", err: "K_ENV"},
		"command": {
			cmd: `vault read -field=key "secret/my key"`,
			run: func(_ context.Context, argv []string) ([]byte, error) {
				assert.Equal(t, []string{"vault", "read", "-field=key", "secret/my key"}, argv)
				return []byte("from-cmd\n"), nil
			},
			key: "from-cmd",
		},
		"command fails": {
			cmd: "get-key --now",
			run: func(context.Context, []string) ([]byte, error) {
				return []byte("leaked-output"), errors.New("boom leaked-output")
			},
			err: `"get-key"`,
		},
		"command prints nothing": {
			cmd: "get-key",
			run: func(context.Context, []string) ([]byte, error) { return []byte("  \n"), nil },
			err: "printed nothing",
		},
		"bad quoting": {cmd: `get-key "unterminated`, err: "not a valid command line"},
	}
	for name, u := range uu {
		t.Run(name, func(t *testing.T) {
			if u.run != nil {
				old := runCommand
				runCommand = u.run
				t.Cleanup(func() { runCommand = old })
			}
			if u.setEnv != "" {
				t.Setenv(u.env, u.setEnv)
			}
			ks := &keySource{cfg: &config.Agent{APIKeyEnv: u.env, APIKeyCommand: u.cmd}}
			key, err := ks.get(t.Context())
			if u.err != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), u.err)
				assert.NotContains(t, err.Error(), "leaked-output")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, u.key, key)
		})
	}
}

func TestKeyCommandRunsOnceWithoutShell(t *testing.T) {
	var calls atomic.Int32
	old := runCommand
	runCommand = func(context.Context, []string) ([]byte, error) {
		calls.Add(1)
		return []byte("k"), nil
	}
	t.Cleanup(func() { runCommand = old })

	ks := &keySource{cfg: &config.Agent{APIKeyCommand: "pass show a"}}
	for range 3 {
		_, err := ks.get(t.Context())
		require.NoError(t, err)
	}
	assert.EqualValues(t, 1, calls.Load())
}

func TestRunCommand(t *testing.T) {
	out, err := runCommand(t.Context(), []string{"echo", "$HOME", "a b"})
	require.NoError(t, err)
	assert.Equal(t, "$HOME a b\n", string(out))

	_, err = runCommand(t.Context(), []string{"definitely-not-a-command-k9s"})
	require.Error(t, err)
	assert.Equal(t, "command not found", exitText(err))
}

func TestIdleTimeout(t *testing.T) {
	rp := newReplay(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{}}\n\n"))
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	c := cfgFor(t, config.AgentProviderAnthropic, rp.srv.URL)
	c.RequestTimeout = "150ms"
	start := time.Now()
	_, err := run(t, newProvider(t, c), &simpleReq)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no data from the model endpoint")
	assert.Less(t, time.Since(start), 5*time.Second)
}

func TestCancelMidStream(t *testing.T) {
	for _, kind := range []string{config.AgentProviderAnthropic, config.AgentProviderOpenAI} {
		t.Run(kind, func(t *testing.T) {
			sent := make(chan struct{})
			rp := newReplay(t, func(_ int, w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				if kind == config.AgentProviderOpenAI {
					_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"one\"}}]}\n\n"))
				} else {
					_, _ = w.Write([]byte("event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"one\"}}\n\n"))
				}
				w.(http.Flusher).Flush()
				close(sent)
				<-r.Context().Done()
			})
			ctx, cancel := context.WithCancel(t.Context())
			s, err := newProvider(t, cfgFor(t, kind, rp.srv.URL)).Stream(ctx, simpleReq)
			require.NoError(t, err)
			defer func() { _ = s.Close() }()

			ev, err := s.Recv()
			require.NoError(t, err)
			assert.Equal(t, "one", ev.Text)
			<-sent
			go func() {
				time.Sleep(20 * time.Millisecond)
				cancel()
			}()
			_, err = s.Recv()
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

func TestCancelBeforeResponse(t *testing.T) {
	started := make(chan struct{})
	rp := newReplay(t, func(_ int, _ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	})
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-started
		cancel()
	}()
	_, err := newProvider(t, cfgFor(t, config.AgentProviderAnthropic, rp.srv.URL)).Stream(ctx, simpleReq)
	require.ErrorIs(t, err, context.Canceled)
}

func TestEndpointJoinsQuery(t *testing.T) {
	c := cfgFor(t, config.AgentProviderOpenAI, "https://example.com/openai/deployments/d/")
	c.QueryParams = map[string]string{"api-version": "2024-02-01"}
	p, err := New(c, nil)
	require.NoError(t, err)
	assert.Equal(t, "https://example.com/openai/deployments/d/chat/completions?api-version=2024-02-01", p.(*openai).endpoint("/chat/completions"))
}

func TestProviderIdentity(t *testing.T) {
	p := newProvider(t, cfgFor(t, config.AgentProviderAnthropic, "http://localhost"))
	assert.Equal(t, "anthropic", p.Name())
	assert.Equal(t, "test-model", p.Model())
	p = newProvider(t, cfgFor(t, config.AgentProviderOpenAI, "http://localhost"))
	assert.Equal(t, "openai", p.Name())
}
