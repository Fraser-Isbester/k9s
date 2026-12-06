// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
)

// IstioExporter answers the traffic queries of one service as a Prometheus that
// scrapes its sidecars would. It answers the exact queries the prom builders
// make from Sel, M, Window and Lookback, and refuses any other: a query that
// changes can't go unnoticed.
type IstioExporter struct {
	Sel prom.TrafficSel
	M   prom.TrafficMetrics
	// Window and Lookback are those of the queries.
	Window, Lookback time.Duration
	// Present tells whether the service reported requests within the lookback.
	Present bool
	// Inbound and Errors are request rates by source cluster, Pods by pod. An
	// idle service has rates of zero: a map with no entries is no series at all.
	Inbound, Errors, Pods map[string]float64
	// P50 and P99 are latencies in milliseconds.
	P50, P99 float64
	// Delay holds an answer back.
	Delay time.Duration
	// Fail is an HTTP status to answer with instead of the data, when not 0.
	Fail int
	// Others answers the queries that are not the mesh's own, such as the ones
	// the header makes for nodes and pods: a Prometheus that has the series of
	// the sidecars has those too. Without it they are refused, so that a query
	// that changes can't go unnoticed.
	Others func(q string) (status int, body string)
	// MultiCluster makes the Prometheus hold the series of several clusters.
	MultiCluster bool
	// Queries counts the queries that were not housekeeping.
	Queries atomic.Int64

	mx sync.Mutex
}

// Update changes the exporter while it serves.
func (e *IstioExporter) Update(fn func(e *IstioExporter)) {
	e.mx.Lock()
	defer e.mx.Unlock()
	fn(e)
}

// Answer is a handler for SetPrometheus.
func (e *IstioExporter) Answer(q string) (status int, body string) {
	now := time.Now()
	switch {
	case q == "vector(1)":
		return http.StatusOK, PromVector(now, PromSample{Value: "1"})
	case strings.HasPrefix(q, "count(count by (cluster)"):
		e.mx.Lock()
		multi := e.MultiCluster
		e.mx.Unlock()
		n := "1"
		if multi {
			n = "2"
		}

		return http.StatusOK, PromVector(now, PromSample{Value: n})
	}
	e.Queries.Add(1)

	e.mx.Lock()
	delay, fail := e.Delay, e.Fail
	e.mx.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	if fail != 0 {
		return fail, PromError("execution", "injected failure")
	}

	e.mx.Lock()
	defer e.mx.Unlock()
	switch q {
	case prom.TrafficPresent(e.M, e.Sel, e.Lookback):
		if !e.Present {
			return http.StatusOK, PromVector(now)
		}

		return http.StatusOK, PromVector(now, PromSample{Value: "1"})
	case prom.TrafficInbound(e.M, e.Sel, e.Window):
		return http.StatusOK, PromVector(now, bySource(e.Inbound)...)
	case prom.TrafficErrors(e.M, e.Sel, e.Window):
		return http.StatusOK, PromVector(now, bySource(e.Errors)...)
	case prom.TrafficPods(e.M, e.Sel, e.Window):
		return http.StatusOK, PromVector(now, e.byPod()...)
	case prom.TrafficLatency(e.M, e.Sel, e.Window):
		f := func(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

		return http.StatusOK, PromVector(now,
			PromSample{Labels: map[string]string{"q": "p50"}, Value: f(e.P50)},
			PromSample{Labels: map[string]string{"q": "p99"}, Value: f(e.P99)})
	}

	if e.Others != nil && !isTraffic(q) {
		return e.Others(q)
	}

	return http.StatusBadRequest, PromError("bad_data", "unexpected query: "+q)
}

func bySource(m map[string]float64) []PromSample {
	ss := make([]PromSample, 0, len(m))
	for _, k := range sortedKeys(m) {
		ss = append(ss, PromSample{
			Labels: map[string]string{"source_cluster": k},
			Value:  strconv.FormatFloat(m[k], 'f', -1, 64),
		})
	}

	return ss
}

// byPod labels the pods as the first of the pod labels says.
func (e *IstioExporter) byPod() []PromSample {
	label := "pod"
	if len(e.M.PodLabels) > 0 {
		label = e.M.PodLabels[0]
	}
	ss := make([]PromSample, 0, len(e.Pods))
	for _, k := range sortedKeys(e.Pods) {
		ss = append(ss, PromSample{
			Labels: map[string]string{label: k},
			Value:  strconv.FormatFloat(e.Pods[k], 'f', -1, 64),
		})
	}

	return ss
}

func sortedKeys(m map[string]float64) []string {
	kk := make([]string, 0, len(m))
	for k := range m {
		kk = append(kk, k)
	}
	slices.Sort(kk)

	return kk
}

// isTraffic tells the queries that are about the mesh's requests: a changed
// builder is refused even where Others answers the rest.
func isTraffic(q string) bool {
	return strings.Contains(q, "istio_requests_total") || strings.Contains(q, "istio_request_duration")
}
