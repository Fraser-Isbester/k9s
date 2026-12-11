// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client_test

import (
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// urlMetrics returns a metrics server querying a Prometheus at url.
func urlMetrics(t *testing.T, tweak func(*client.MetricsSpec)) *client.MetricsServer {
	t.Helper()

	spec := &client.MetricsSpec{Name: "direct", Kind: client.PrometheusKind, Matchers: `cluster="c1"`}
	tweak(spec)
	conn := client.NewTestAPIClient()
	conn.Config().SetMetricsSpec(spec)

	return client.DialMetrics(conn)
}

func TestPromURLTransport(t *testing.T) {
	var (
		reqs atomic.Int32
		got  atomic.Pointer[http.Request]
	)
	fn := podsProm(3)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqs.Add(1)
		got.Store(r)
		code, body := fn(r.URL.Query().Get("query"))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	m := urlMetrics(t, func(s *client.MetricsSpec) {
		s.URL, s.PathPrefix = srv.URL+"/base/", "/prom"
	})

	pods, err := m.FetchPodsMetrics(context.Background(), "team-a")
	require.NoError(t, err)
	assert.Len(t, pods.Items, 3)
	assert.Equal(t, int32(2), reqs.Load())

	r := got.Load()
	assert.Equal(t, "/base/prom/api/v1/query", r.URL.Path)
	assert.Equal(t, http.MethodGet, r.Method)
	assert.Equal(t, "3s", r.URL.Query().Get("timeout"))
	assert.Empty(t, r.Header.Get("Authorization"), "no credentials are sent to a direct url")
	assert.Equal(t, "prometheus "+srv.URL+"/base/", m.Status().Source)
	assert.Equal(t, client.MetricsOK, m.Status().State)
}

func TestPromURLErrors(t *testing.T) {
	uu := map[string]struct {
		h http.HandlerFunc
		e string
	}{
		"bad data": {func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(fakecluster.PromError("bad_data", "parse error at char 5")))
		}, "bad_data: parse error at char 5"},
		"server error": {func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "oops", http.StatusInternalServerError)
		}, "500 Internal Server Error"},
		"gateway": {func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "<html>bad gateway</html>", http.StatusBadGateway)
		}, "502"},
		"not prometheus": {func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("<html>sign in</html>"))
		}, "unexpected response"},
		"matrix": {func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		}, "unsupported result type"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			srv := httptest.NewServer(u.h)
			defer srv.Close()
			m := urlMetrics(t, func(s *client.MetricsSpec) { s.URL = srv.URL })

			_, err := m.FetchPodsMetrics(context.Background(), "team-a")
			require.Error(t, err)
			assert.Contains(t, err.Error(), u.e)
			assert.Equal(t, client.MetricsFailed, m.Status().State)
		})
	}
}

func TestPromURLTimeout(t *testing.T) {
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()
	defer close(done)
	m := urlMetrics(t, func(s *client.MetricsSpec) {
		s.URL, s.Timeout, s.Wait = srv.URL, 100*time.Millisecond, 2*time.Second
	})

	start := time.Now()
	_, err := m.FetchPodsMetrics(context.Background(), "team-a")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "deadline exceeded")
	assert.Less(t, time.Since(start), time.Second)
}

func TestPromURLUnreachable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	m := urlMetrics(t, func(s *client.MetricsSpec) { s.URL = url })

	_, err := m.FetchPodsMetrics(context.Background(), "team-a")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "connection refused")
}

func TestPromURLTLS(t *testing.T) {
	fn := podsProm(1)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, body := fn(r.URL.Query().Get("query"))
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))

	uu := map[string]struct {
		tweak func(*client.MetricsSpec)
		e     string
	}{
		"untrusted": {func(*client.MetricsSpec) {}, "certificate"},
		"insecure":  {func(s *client.MetricsSpec) { s.TLSInsecure = true }, ""},
		"known ca":  {func(s *client.MetricsSpec) { s.CAFile = ca }, ""},
		"empty ca":  {func(s *client.MetricsSpec) { s.CAFile = os.DevNull }, "no certificate found"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			m := urlMetrics(t, func(s *client.MetricsSpec) {
				s.URL = srv.URL
				u.tweak(s)
			})

			pods, err := m.FetchPodsMetrics(context.Background(), "team-a")
			if u.e != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), u.e)
				return
			}
			require.NoError(t, err)
			assert.Len(t, pods.Items, 1)
		})
	}
}

func TestPromQueryRunsAnyPromQL(t *testing.T) {
	var seen atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen.Store(r.URL.Query().Get("query"))
		_, _ = w.Write([]byte(fakecluster.PromVector(time.Now(), fakecluster.PromSample{Labels: map[string]string{"a": "b"}, Value: "7"})))
	}))
	defer srv.Close()
	m := urlMetrics(t, func(s *client.MetricsSpec) { s.URL = srv.URL })

	vv, err := m.Query(context.Background(), "my_metric")
	require.NoError(t, err)
	require.Len(t, vv, 1)
	assert.InDelta(t, 7, vv[0].Value, 0)
	assert.Equal(t, "my_metric", seen.Load())
}

func TestPromQueryRefusesSeveralClusters(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(fakecluster.PromVector(time.Now(),
			fakecluster.PromSample{Labels: map[string]string{"cluster": "a"}, Value: "1"},
			fakecluster.PromSample{Labels: map[string]string{"cluster": "b"}, Value: "1"})))
	}))
	defer srv.Close()
	m := urlMetrics(t, func(s *client.MetricsSpec) { s.URL, s.Matchers = srv.URL, "" })

	_, err := m.Query(context.Background(), "x")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "matchers required")
}

func TestMetricsStatusShort(t *testing.T) {
	uu := map[string]struct {
		s client.MetricsStatus
		e string
	}{
		"ms":            {client.MetricsStatus{Kind: client.MetricsServerKind}, "ms"},
		"ms failed":     {client.MetricsStatus{Kind: client.MetricsServerKind, State: client.MetricsFailed}, "ms ✗"},
		"prom":          {client.MetricsStatus{Kind: client.PrometheusKind}, "prom"},
		"prom stale":    {client.MetricsStatus{Kind: client.PrometheusKind, State: client.MetricsStale}, "prom stale"},
		"prom fallback": {client.MetricsStatus{Kind: client.PrometheusKind, State: client.MetricsFallback}, "ms fallback"},
		"prom failed":   {client.MetricsStatus{Kind: client.PrometheusKind, State: client.MetricsFailed}, "prom ✗"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.e, u.s.Short())
		})
	}
}

func TestServiceRefString(t *testing.T) {
	assert.Equal(t, "monitoring/http:prometheus-operated:9090", client.ServiceRef{Namespace: "monitoring", Name: "prometheus-operated", Port: "9090", Scheme: "http"}.String())
	assert.Equal(t, "ns/svc", client.ServiceRef{Namespace: "ns", Name: "svc"}.String())
	assert.Equal(t, "ns/svc:80", client.ServiceRef{Namespace: "ns", Name: "svc", Port: "80"}.String())
}

func TestPromQueryRangeUsesSpecTransport(t *testing.T) {
	var path atomic.Value
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path.Store(r.URL.Path)
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"a":"b"},"values":[[1700000000,"1"],[1700000060,"2"]]}]}}`))
	}))
	defer srv.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))

	// Untrusted: the range path honours the spec's TLS settings like the instant path.
	m := urlMetrics(t, func(s *client.MetricsSpec) { s.URL = srv.URL })
	now := time.Now()
	_, _, err := m.QueryRange(context.Background(), "up", now.Add(-time.Hour), now, time.Minute)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "certificate")

	m = urlMetrics(t, func(s *client.MetricsSpec) { s.URL, s.CAFile, s.PathPrefix = srv.URL, ca, "/prom" })
	mx, _, err := m.QueryRange(context.Background(), "up", now.Add(-time.Hour), now, time.Minute)
	require.NoError(t, err)
	require.Len(t, mx, 1)
	assert.Len(t, mx[0].Points, 2)
	assert.Equal(t, "/prom/api/v1/query_range", path.Load())
}

func TestPromQueryRangeNoSource(t *testing.T) {
	m := client.DialMetrics(client.NewTestAPIClient())
	_, _, err := m.QueryRange(context.Background(), "up", time.Now().Add(-time.Hour), time.Now(), time.Minute)
	assert.ErrorIs(t, err, client.ErrNoQuerySource)
}
