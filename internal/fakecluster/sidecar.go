// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// SidecarStats is the stats of the sidecar of one pod of a service, in the
// Prometheus text format, as Envoy serves them on port 15090. Its counters grow
// with the time since the first scrape, at the rates it is given.
type SidecarStats struct {
	// Namespace and Service are the destination of the requests, MeshID the
	// cluster they are served by.
	Namespace, Service, MeshID string
	// Rates are requests per second by source cluster, and Errors the part of
	// them answered 503. An idle service has none.
	Rates, Errors map[string]float64
	// Scrapes counts the requests served, Refused those that were not a GET of
	// the stats.
	Scrapes, Refused atomic.Int64

	mx    sync.Mutex
	start time.Time
}

// ServeHTTP serves the stats, and nothing else.
func (s *SidecarStats) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.Path != "/stats/prometheus" {
		s.Refused.Add(1)
		http.Error(w, "not the stats", http.StatusNotFound)

		return
	}
	s.Scrapes.Add(1)
	s.mx.Lock()
	if s.start.IsZero() {
		s.start = time.Now()
	}
	secs := time.Since(s.start).Seconds()
	s.mx.Unlock()
	rates, errs := s.Rates, s.Errors
	ns, svc, mesh := s.Namespace, s.Service, s.MeshID

	var b strings.Builder
	b.WriteString("# TYPE envoy_server_live gauge\nenvoy_server_live 1\n# TYPE istio_requests_total counter\n")
	srcs := make([]string, 0, len(rates))
	for src := range rates {
		srcs = append(srcs, src)
	}
	sort.Strings(srcs)

	series := func(name, src, extra string, v float64) {
		fmt.Fprintf(&b, "%s{reporter=\"destination\",source_cluster=%q,destination_service_name=%q,destination_service_namespace=%q,destination_cluster=%q%s} %d\n",
			name, src, svc, ns, mesh, extra, int64(v))
	}
	var total float64
	for _, src := range srcs {
		bad := errs[src] * secs
		ok := rates[src]*secs - bad
		total += rates[src] * secs
		series("istio_requests_total", src, `,response_code="200"`, ok)
		if bad > 0 {
			series("istio_requests_total", src, `,response_code="503"`, bad)
		}
	}
	// Six in ten of what was served took 10 ms or less, the rest up to 100 ms.
	b.WriteString("# TYPE istio_request_duration_milliseconds histogram\n")
	if total > 0 {
		for _, le := range []struct {
			le   string
			frac float64
		}{{"10", 0.6}, {"100", 1}, {"+Inf", 1}} {
			series("istio_request_duration_milliseconds_bucket", "alpha", fmt.Sprintf(",response_code=\"200\",le=%q", le.le), total*le.frac)
		}
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = w.Write([]byte(b.String()))
}
