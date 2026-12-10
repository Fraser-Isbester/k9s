// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"

	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/source"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type apiDialer struct{ host string }

func (d apiDialer) Dial() (kubernetes.Interface, error) {
	return kubernetes.NewForConfig(&rest.Config{Host: d.host})
}

type request struct{ method, path, query string }

// apiServer answers every request as told, and keeps what it was asked.
func apiServer(t *testing.T, code int, body string) (host string, seen func() []request) {
	t.Helper()
	var (
		mx  sync.Mutex
		got []request
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mx.Lock()
		got = append(got, request{r.Method, r.URL.Path, r.URL.RawQuery})
		mx.Unlock()
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)

	return srv.URL, func() []request {
		mx.Lock()
		defer mx.Unlock()

		return append([]request(nil), got...)
	}
}

func TestPodScraperIsOneGetOfTheStatsOfThePod(t *testing.T) {
	host, seen := apiServer(t, http.StatusOK, "istio_requests_total 1\n")

	rc, err := newPodScraper(apiDialer{host}).Scrape(context.Background(), "shop", "web-abc")

	require.NoError(t, err)
	b, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, "istio_requests_total 1\n", string(b))
	reqs := seen()
	require.Len(t, reqs, 1)
	assert.Equal(t, http.MethodGet, reqs[0].method)
	assert.Equal(t, "/api/v1/namespaces/shop/pods/web-abc:15090/proxy/stats/prometheus", reqs[0].path)
	assert.Equal(t, "usedonly=", reqs[0].query)
}

func TestSidecarAsksTheAPIServerForTheFamiliesItReads(t *testing.T) {
	host, seen := apiServer(t, http.StatusOK, "")
	sc := &source.Sidecar{Scraper: newPodScraper(apiDialer{host})}
	tg := source.Target{PodsKnown: true, Pods: []flow.PodInfo{{Name: "web-abc", Ready: true, Sidecar: true}}}
	tg.Service = flow.ServiceRef{Namespace: "shop", Name: "web"}

	sc.Sample(context.Background(), tg)

	reqs := seen()
	require.Len(t, reqs, 1)
	assert.Equal(t, "/api/v1/namespaces/shop/pods/web-abc:15090/proxy/stats/prometheus", reqs[0].path)
	assert.Equal(t, "istio_requests_total|istio_request_duration_milliseconds_bucket", mustQuery(t, reqs[0].query).Get("filter"))
	assert.Contains(t, mustQuery(t, reqs[0].query), "usedonly")
}

func mustQuery(t *testing.T, raw string) url.Values {
	t.Helper()
	v, err := url.ParseQuery(raw)
	require.NoError(t, err)

	return v
}

func TestPodScraperWordsWhatTheAPIServerRefuses(t *testing.T) {
	uu := map[string]struct {
		code int
		want string
	}{
		"forbidden":    {http.StatusForbidden, "forbidden: needs get on pods/proxy"},
		"unauthorized": {http.StatusUnauthorized, "unauthorized"},
		"gone":         {http.StatusNotFound, "pod or stats not found"},
		"no sidecar":   {http.StatusServiceUnavailable, "sidecar not answering (http 503)"},
		"gateway":      {http.StatusBadGateway, "sidecar not answering (http 502)"},
		"other":        {http.StatusTeapot, "http status 418"},
	}
	for name, u := range uu {
		t.Run(name, func(t *testing.T) {
			host, _ := apiServer(t, u.code, `{"kind":"Status","message":"SECRET BODY"}`)

			_, err := newPodScraper(apiDialer{host}).Scrape(context.Background(), "shop", "web")

			require.EqualError(t, err, u.want, "what the server answered is not repeated")
		})
	}
}

func TestPodScraperWithoutAConnection(t *testing.T) {
	_, err := newPodScraper(nil).Scrape(context.Background(), "shop", "web")

	require.EqualError(t, err, "not connected")
}
