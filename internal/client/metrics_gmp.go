// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/auth/credentials"
	"github.com/derailed/k9s/internal/client/prom"
)

const (
	// DefaultGMPRateLimit is the minimum interval between upstream GMP queries.
	DefaultGMPRateLimit = 15 * time.Second
	gmpScope            = "https://www.googleapis.com/auth/monitoring.read"
	gmpEndpointFormat   = "https://monitoring.googleapis.com/v1/projects/%s/location/global/prometheus"
	gmpQueryTimeout     = 10 * time.Second
)

// GMPQuerier queries Google Cloud Managed Service for Prometheus (GMP) directly
// using GCP Application Default Credentials (ADC).
type GMPQuerier struct {
	cluster     GKECluster
	baseURL     string
	hc          *http.Client
	tokenFn     func(context.Context) (string, error)
	minInterval time.Duration
	now         func() time.Time

	mu    sync.Mutex
	cache map[string]Answer
}

// NewGMPQuerier creates a zero-config GMP PromQL querier for a GKE cluster.
func NewGMPQuerier(cluster GKECluster) *GMPQuerier {
	return &GMPQuerier{
		cluster:     cluster,
		baseURL:     fmt.Sprintf(gmpEndpointFormat, url.PathEscape(cluster.Project)),
		hc:          &http.Client{Timeout: gmpQueryTimeout},
		tokenFn:     defaultADCToken,
		minInterval: DefaultGMPRateLimit,
		now:         time.Now,
		cache:       make(map[string]Answer),
	}
}

// Matchers returns the GMP label matchers scoping queries to this cluster.
func (g *GMPQuerier) Matchers() string { return g.cluster.Matchers() }

// Status reports the metrics status for GMP.
func (g *GMPQuerier) Status() MetricsStatus {
	return MetricsStatus{Source: "gmp", Kind: PrometheusKind}
}

// QueryBatch executes PromQL instant queries against GMP. An expression is
// sent upstream at most once per rate limit window: within it, its last answer
// is served, with the time it was read.
func (g *GMPQuerier) QueryBatch(ctx context.Context, _ Batch, qq ...string) ([]Answer, error) {
	if len(qq) == 0 {
		return nil, nil
	}
	now := g.now()
	out := make([]Answer, len(qq))
	var missing []int

	g.mu.Lock()
	for i, q := range qq {
		if a, ok := g.cache[q]; ok && now.Sub(a.At) < g.minInterval {
			out[i] = a
			continue
		}
		missing = append(missing, i)
	}
	g.mu.Unlock()
	if len(missing) == 0 {
		return out, nil
	}

	cl := prom.New(g, gmpQueryTimeout)
	for _, i := range missing {
		vec, _, err := cl.Instant(ctx, qq[i], time.Time{})
		if err != nil {
			return nil, sanitizeGMPError(err)
		}
		out[i] = Answer{Vec: vec, At: now}
	}

	g.mu.Lock()
	// What is too old to be served again is dropped: expressions change with
	// what is looked at, and the cache must not grow with them.
	for q, a := range g.cache {
		if now.Sub(a.At) >= g.minInterval {
			delete(g.cache, q)
		}
	}
	for _, i := range missing {
		g.cache[qq[i]] = out[i]
	}
	g.mu.Unlock()

	return out, nil
}

// Get implements prom.Doer.
func (g *GMPQuerier) Get(ctx context.Context, path string, params url.Values) ([]byte, error) {
	tok, err := g.tokenFn(ctx)
	if err != nil {
		return nil, fmt.Errorf("gcp adc token: %w", sanitizeGMPError(err))
	}
	if tok == "" {
		return nil, errors.New("gcp adc token: empty token")
	}

	u, err := url.Parse(strings.TrimRight(g.baseURL, "/") + "/" + strings.TrimLeft(path, "/"))
	if err != nil {
		return nil, err
	}
	u.RawQuery = params.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), http.NoBody)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+tok)

	resp, err := g.hc.Do(req)
	if err != nil {
		return nil, sanitizeToken(err, tok)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMetricsBody))
	if err != nil {
		return nil, sanitizeToken(err, tok)
	}
	if resp.StatusCode >= http.StatusBadRequest {
		msg := fmt.Sprintf("gmp http %d", resp.StatusCode)
		if b := strings.TrimSpace(string(body)); b != "" {
			b = strings.ReplaceAll(b, tok, "[REDACTED]")
			msg += ": " + b[:min(len(b), 200)]
		}
		// The body is parsed for its error by the caller: the token is kept
		// out of it too.
		return redactToken(body, tok), &prom.StatusError{Status: resp.StatusCode, Msg: msg}
	}

	return redactToken(body, tok), nil
}

// adc holds the application default credentials once they are found: they
// cache and renew their token, where detecting them anew for every query costs
// a round trip to the token endpoint each time. A failure is not kept, so that
// logging in does not take a restart.
var adc struct {
	mx    sync.Mutex
	creds *auth.Credentials
}

func defaultADCToken(ctx context.Context) (string, error) {
	adc.mx.Lock()
	creds := adc.creds
	if creds == nil {
		var err error
		creds, err = credentials.DetectDefault(&credentials.DetectOptions{
			Scopes: []string{gmpScope},
		})
		if err != nil {
			adc.mx.Unlock()
			return "", err
		}
		adc.creds = creds
	}
	adc.mx.Unlock()

	tok, err := creds.Token(ctx)
	if err != nil {
		return "", err
	}

	return tok.Value, nil
}

func redactToken(body []byte, tok string) []byte {
	if tok == "" || !bytes.Contains(body, []byte(tok)) {
		return body
	}

	return bytes.ReplaceAll(body, []byte(tok), []byte("[REDACTED]"))
}

func sanitizeToken(err error, tok string) error {
	if err == nil || tok == "" {
		return err
	}
	if strings.Contains(err.Error(), tok) {
		return errors.New(strings.ReplaceAll(err.Error(), tok, "[REDACTED]"))
	}

	return err
}

func sanitizeGMPError(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if strings.Contains(strings.ToLower(msg), "bearer ") {
		return errors.New("gmp request failed (credentials redacted)")
	}

	return err
}
