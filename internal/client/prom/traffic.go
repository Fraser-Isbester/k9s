// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom

import (
	"strings"
	"time"
)

// TrafficSel selects the requests a service serves. MeshID is the mesh's
// own name for the cluster the service runs in, and Matchers are extra label
// matchers, without braces: both are optional.
type TrafficSel struct{ Namespace, Service, MeshID, Matchers string }

// TrafficMetrics names the series of the mesh, and the labels that tell the
// pod that served a request. The first non empty label wins.
type TrafficMetrics struct {
	Requests, Duration string
	PodLabels          []string
}

// DefaultTrafficMetrics returns the Istio series. Istio doesn't label the pod:
// it comes from the scrape configuration, hence the list.
func DefaultTrafficMetrics() TrafficMetrics {
	return TrafficMetrics{
		Requests:  "istio_requests_total",
		Duration:  "istio_request_duration_milliseconds_bucket",
		PodLabels: []string{labelPod, "kubernetes_pod_name", "pod_name"},
	}
}

// selector renders the matchers of the requests served by the service. The
// destination's report counts a request once, whoever the caller is.
func (s *TrafficSel) selector(extra ...string) string {
	b := []string{
		`reporter="destination"`,
		"destination_service_namespace=" + Quote(s.Namespace),
		"destination_service_name=" + Quote(s.Service),
	}
	if s.MeshID != "" {
		b = append(b, "destination_cluster="+Quote(s.MeshID))
	}
	if m := strings.TrimSpace(s.Matchers); m != "" {
		b = append(b, m)
	}

	return "{" + strings.Join(append(b, extra...), ",") + "}"
}

// TrafficPresent is non empty when the service reported requests within the lookback.
func TrafficPresent(m TrafficMetrics, s TrafficSel, lookback time.Duration) string {
	return "group(present_over_time(" + m.Requests + s.selector() + "[" + duration(lookback) + "]))"
}

// TrafficDestinations counts the clusters whose sidecars report requests to
// the service: more than one, and a selector that names no cluster reads them
// all as one.
func TrafficDestinations(m TrafficMetrics, s TrafficSel, w time.Duration) string {
	return "count(count by (destination_cluster) (present_over_time(" + m.Requests + s.selector() + "[" + duration(w) + "])))"
}

// TrafficInbound is the request rate per source cluster.
func TrafficInbound(m TrafficMetrics, s TrafficSel, w time.Duration) string {
	return "sum by (source_cluster) (rate(" + m.Requests + s.selector() + "[" + duration(w) + "]))"
}

// TrafficErrors is the rate of server errors per source cluster.
func TrafficErrors(m TrafficMetrics, s TrafficSel, w time.Duration) string {
	sel := s.selector(`response_code=~"5.."`)

	return "sum by (source_cluster) (rate(" + m.Requests + sel + "[" + duration(w) + "]))"
}

// TrafficPods is the request rate per pod, under every label a pod may come as.
func TrafficPods(m TrafficMetrics, s TrafficSel, w time.Duration) string {
	return "sum by (" + strings.Join(m.PodLabels, ", ") + ") (rate(" + m.Requests + s.selector() + "[" + duration(w) + "]))"
}

// TrafficLatency is the median and the 99th percentile of the latency in
// milliseconds, told apart by their q label.
func TrafficLatency(m TrafficMetrics, s TrafficSel, w time.Duration) string {
	q := func(quantile, name string) string {
		return `label_replace(histogram_quantile(` + quantile + `, sum by (le) (rate(` + m.Duration + s.selector() +
			`[` + duration(w) + `]))), "q", "` + name + `", "", "")`
	}

	return q("0.5", "p50") + " or " + q("0.99", "p99")
}

// PodOf returns the pod a TrafficPods sample is of, or "" when it has none.
func (m TrafficMetrics) PodOf(labels map[string]string) string {
	for _, l := range m.PodLabels {
		if v := labels[l]; v != "" {
			return v
		}
	}

	return ""
}
