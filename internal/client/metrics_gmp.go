// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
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

	mu     sync.Mutex
	lastAt time.Time
	cache  map[string]Answer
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

// QueryBatch executes PromQL instant queries against GMP, enforcing the 15s rate limit.
func (g *GMPQuerier) QueryBatch(ctx context.Context, _ Batch, qq ...string) ([]Answer, error) {
	if len(qq) == 0 {
		return nil, nil
	}
	now := g.now()

	g.mu.Lock()
	if !g.lastAt.IsZero() && now.Sub(g.lastAt) < g.minInterval {
		cached := make([]Answer, 0, len(qq))
		allHit := true
		for _, q := range qq {
			a, ok := g.cache[q]
			if !ok {
				allHit = false
				break
			}
			cached = append(cached, a)
		}
		if allHit {
			g.mu.Unlock()
			return cached, nil
		}
	}
	g.mu.Unlock()

	cl := prom.New(g, gmpQueryTimeout)
	out := make([]Answer, len(qq))
	for i, q := range qq {
		vec, _, err := cl.Instant(ctx, q, time.Time{})
		if err != nil {
			return nil, sanitizeGMPError(err)
		}
		out[i] = Answer{Vec: vec, At: now}
	}

	g.mu.Lock()
	g.lastAt = now
	for i, q := range qq {
		g.cache[q] = out[i]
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
		return body, &prom.StatusError{Status: resp.StatusCode, Msg: msg}
	}

	return body, nil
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
