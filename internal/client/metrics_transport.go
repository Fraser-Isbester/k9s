// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/derailed/k9s/internal/client/prom"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// maxMetricsBody caps what a source may send back.
const maxMetricsBody = 64 << 20

// serviceDoer reaches a Service through the API server proxy, with the kube
// identity. It only ever issues GETs, so "get services/proxy" is all it needs.
type serviceDoer struct {
	conn   Connection
	ref    ServiceRef
	prefix string
}

// Get implements prom.Doer.
func (d *serviceDoer) Get(ctx context.Context, path string, params url.Values) ([]byte, error) {
	dial, err := d.conn.Dial()
	if err != nil {
		return nil, err
	}
	pp := make(map[string]string, len(params))
	for k := range params {
		pp[k] = params.Get(k)
	}

	body, err := dial.CoreV1().Services(d.ref.Namespace).
		ProxyGet(d.ref.Scheme, d.ref.Name, d.ref.Port, joinPath(d.prefix, path), pp).
		DoRaw(ctx)
	if err == nil {
		return body, nil
	}

	var st apierrors.APIStatus
	if !errors.As(err, &st) {
		return body, err
	}
	code := int(st.Status().Code)
	msg := fmt.Sprintf("http status %d", code)
	if b := strings.TrimSpace(string(body)); b != "" {
		msg += ": " + b[:min(len(b), 200)]
	}
	switch code {
	case http.StatusForbidden:
		msg = "forbidden: get services/proxy in " + d.ref.Namespace
	case http.StatusNotFound:
		msg = fmt.Sprintf("service %s/%s not found", d.ref.Namespace, d.ref.Name)
	case http.StatusServiceUnavailable:
		msg = fmt.Sprintf("service %s/%s has no ready endpoints", d.ref.Namespace, d.ref.Name)
	}

	return body, &prom.StatusError{Status: code, Msg: msg}
}

// urlDoer reaches Prometheus directly. No kube credentials are ever attached.
type urlDoer struct {
	base   *url.URL
	prefix string
	hc     *http.Client
}

func newURLDoer(s *MetricsSpec) (*urlDoer, error) {
	u, err := url.Parse(s.URL)
	if err != nil {
		return nil, fmt.Errorf("invalid url %q: %w", s.URL, err)
	}
	if (u.Scheme != schemeHTTP && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("invalid url %q: want http(s)://host[:port]", s.URL)
	}

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = http.ProxyFromEnvironment
	if s.TLSInsecure || s.CAFile != "" {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: s.TLSInsecure} //nolint:gosec // explicit opt in.
		if s.CAFile != "" {
			pem, err := os.ReadFile(s.CAFile)
			if err != nil {
				return nil, fmt.Errorf("unable to read CA file: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("no certificate found in %s", s.CAFile)
			}
			cfg.RootCAs = pool
		}
		tr.TLSClientConfig = cfg
	}

	return &urlDoer{base: u, prefix: s.PathPrefix, hc: &http.Client{Transport: tr}}, nil
}

// Get implements prom.Doer.
func (d *urlDoer) Get(ctx context.Context, path string, params url.Values) ([]byte, error) {
	u := *d.base
	u.Path = strings.TrimRight(u.Path, "/") + "/" + joinPath(d.prefix, path)
	u.RawQuery = params.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), http.NoBody)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := d.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMetricsBody))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return body, &prom.StatusError{Status: resp.StatusCode, Msg: "http status " + resp.Status}
	}

	return body, nil
}

// joinPath appends path to an optional prefix, without a leading slash.
func joinPath(prefix, path string) string {
	prefix = strings.Trim(prefix, "/")
	if prefix == "" {
		return path
	}

	return prefix + "/" + path
}
