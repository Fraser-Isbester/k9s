// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package provider talks to language model endpoints over their streaming
// HTTP APIs: the Messages API (anthropic) and the Chat Completions API (openai).
package provider

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/config"
)

// base is what both adapters share.
type base struct {
	cfg  *config.Agent
	hc   *http.Client
	key  *keySource
	host string
	url  string
}

// New returns the provider the configuration asks for. A nil client gets one
// that honors the proxy environment.
func New(cfg *config.Agent, hc *http.Client) (agent.Provider, error) {
	if cfg == nil {
		return nil, errors.New("no agent configuration")
	}
	if hc == nil {
		hc = &http.Client{Transport: http.DefaultTransport}
	}
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || u.Host == "" {
		return nil, errors.New("agent: baseURL is not a valid URL")
	}
	b := base{cfg: cfg, hc: hc, key: &keySource{cfg: cfg}, host: u.Host, url: strings.TrimRight(cfg.BaseURL, "/")}

	switch cfg.Provider {
	case config.AgentProviderAnthropic:
		return &anthropic{base: b}, nil
	case config.AgentProviderOpenAI:
		return &openai{base: b}, nil
	}

	return nil, fmt.Errorf("agent: unknown provider %q", cfg.Provider)
}

// credential is the value of the auth header for a key.
func (b *base) credential(key string) string {
	if b.cfg.AuthScheme != "" {
		return b.cfg.AuthScheme + " " + key
	}

	return key
}

// endpoint returns the url of a path, with the configured query parameters.
func (b *base) endpoint(path string) string {
	u := b.url + path
	if len(b.cfg.QueryParams) == 0 {
		return u
	}
	q := url.Values{}
	for k, v := range b.cfg.QueryParams {
		q.Set(k, v)
	}

	return u + "?" + q.Encode()
}

// open posts a request and wraps the answer in a stream fed by mk's streamer.
func (b *base) open(ctx context.Context, path string, payload []byte, auth func(http.Header, string), mk func(*sseReader) streamer) (agent.Stream, error) {
	sctx, cancel := context.WithCancel(ctx)
	w := newWatch(b.cfg.Timeout(), cancel)
	target := b.endpoint(path)
	resp, err := b.post(sctx, target, payload, w, auth) //nolint:bodyclose // the stream closes the body.
	if err != nil {
		w.stop()
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		return nil, err
	}

	return &stream{src: mk(newSSEReader(resp.Body)), body: resp.Body, cancel: cancel, w: w, ctx: ctx}, nil
}

// streamer turns server-sent events into stream events.
type streamer interface {
	// next consumes events until it has stream events to return.
	next() ([]agent.StreamEvent, error)
}

// stream drives a streamer and queues what it returns.
type stream struct {
	src    streamer
	body   io.ReadCloser
	cancel context.CancelFunc
	w      *watch
	ctx    context.Context

	q    []agent.StreamEvent
	done bool
}

// Recv implements agent.Stream.
func (s *stream) Recv() (agent.StreamEvent, error) {
	for len(s.q) == 0 {
		if s.done {
			return agent.StreamEvent{}, io.EOF
		}
		ee, err := s.src.next()
		if err != nil {
			if s.ctx.Err() != nil {
				return agent.StreamEvent{}, s.ctx.Err()
			}
			return agent.StreamEvent{}, err
		}
		for i := range ee {
			if ee[i].Kind == agent.StreamDone {
				s.done = true
			}
		}
		s.q = ee
	}
	ev := s.q[0]
	s.q = s.q[1:]

	return ev, nil
}

// Close implements agent.Stream.
func (s *stream) Close() error {
	s.w.stop()
	s.cancel()

	return s.body.Close()
}

// errEarlyEnd is what a stream that stops before its end marker fails with.
var errEarlyEnd = fmt.Errorf("the model endpoint closed the stream early: %w", io.ErrUnexpectedEOF)
