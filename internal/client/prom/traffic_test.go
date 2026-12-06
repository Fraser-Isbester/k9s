// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom_test

import (
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	"github.com/stretchr/testify/assert"
)

const (
	reqs = "istio_requests_total"
	dest = `reporter="destination",destination_service_namespace="bookinfo",destination_service_name="reviews"`
)

func TestTrafficQueriesGolden(t *testing.T) {
	m := prom.DefaultTrafficMetrics()
	s := prom.TrafficSel{Namespace: "bookinfo", Service: "reviews"}
	w := time.Minute

	assert.Equal(t, `group(present_over_time(`+reqs+`{`+dest+`}[1h]))`, prom.TrafficPresent(m, s, time.Hour))
	assert.Equal(t, `sum by (source_cluster) (rate(`+reqs+`{`+dest+`}[1m]))`, prom.TrafficInbound(m, s, w))
	assert.Equal(t,
		`sum by (source_cluster) (rate(`+reqs+`{`+dest+`,response_code=~"5.."}[1m]))`,
		prom.TrafficErrors(m, s, w))
	assert.Equal(t,
		`sum by (pod, kubernetes_pod_name, pod_name) (rate(`+reqs+`{`+dest+`}[1m]))`,
		prom.TrafficPods(m, s, w))

	hist := func(q, name string) string {
		return `label_replace(histogram_quantile(` + q + `, sum by (le) (rate(istio_request_duration_milliseconds_bucket{` + dest + `}[1m]))), "q", "` + name + `", "", "")`
	}
	assert.Equal(t, hist("0.5", "p50")+" or "+hist("0.99", "p99"), prom.TrafficLatency(m, s, w))
}

func TestTrafficSelector(t *testing.T) {
	m := prom.DefaultTrafficMetrics()
	w := time.Minute
	uu := map[string]struct {
		sel  prom.TrafficSel
		want string
	}{
		"plain": {
			sel:  prom.TrafficSel{Namespace: "ns", Service: "svc"},
			want: `reporter="destination",destination_service_namespace="ns",destination_service_name="svc"`,
		},
		"mesh id": {
			sel:  prom.TrafficSel{Namespace: "ns", Service: "svc", MeshID: "east"},
			want: `reporter="destination",destination_service_namespace="ns",destination_service_name="svc",destination_cluster="east"`,
		},
		"matchers": {
			sel:  prom.TrafficSel{Namespace: "ns", Service: "svc", Matchers: `cluster="prod"`},
			want: `reporter="destination",destination_service_namespace="ns",destination_service_name="svc",cluster="prod"`,
		},
		"mesh id then matchers": {
			sel:  prom.TrafficSel{Namespace: "ns", Service: "svc", MeshID: "east", Matchers: ` cluster="prod", job=~"a|b" `},
			want: `reporter="destination",destination_service_namespace="ns",destination_service_name="svc",destination_cluster="east",cluster="prod", job=~"a|b"`,
		},
		"blank matchers": {
			sel:  prom.TrafficSel{Namespace: "ns", Service: "svc", Matchers: "  "},
			want: `reporter="destination",destination_service_namespace="ns",destination_service_name="svc"`,
		},
		"quoting": {
			sel:  prom.TrafficSel{Namespace: `n"s`, Service: `a\b`, MeshID: `x"y`},
			want: `reporter="destination",destination_service_namespace="n\"s",destination_service_name="a\\b",destination_cluster="x\"y"`,
		},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, `sum by (source_cluster) (rate(`+reqs+`{`+u.want+`}[1m]))`, prom.TrafficInbound(m, u.sel, w))
			assert.Equal(t, `sum by (source_cluster) (rate(`+reqs+`{`+u.want+`,response_code=~"5.."}[1m]))`, prom.TrafficErrors(m, u.sel, w))
			assert.Equal(t, `group(present_over_time(`+reqs+`{`+u.want+`}[1h]))`, prom.TrafficPresent(m, u.sel, time.Hour))
		})
	}
}

func TestTrafficWindows(t *testing.T) {
	m := prom.DefaultTrafficMetrics()
	s := prom.TrafficSel{Namespace: "ns", Service: "svc"}
	uu := map[time.Duration]string{
		30 * time.Second:        "30s",
		time.Minute:             "1m",
		90 * time.Second:        "90s",
		2 * time.Hour:           "2h",
		1500 * time.Millisecond: "1500ms",
	}
	for d, want := range uu {
		assert.Contains(t, prom.TrafficInbound(m, s, d), `}[`+want+`]))`)
		assert.Contains(t, prom.TrafficPresent(m, s, d), `}[`+want+`]))`)
	}
}

func TestTrafficCustomMetrics(t *testing.T) {
	m := prom.TrafficMetrics{Requests: "mesh_reqs", Duration: "mesh_lat_bucket", PodLabels: []string{"instance", "pod"}}
	s := prom.TrafficSel{Namespace: "ns", Service: "svc"}
	sel := `{reporter="destination",destination_service_namespace="ns",destination_service_name="svc"}`

	assert.Equal(t, `sum by (instance, pod) (rate(mesh_reqs`+sel+`[1m]))`, prom.TrafficPods(m, s, time.Minute))
	assert.Equal(t, `sum by (source_cluster) (rate(mesh_reqs`+sel+`[1m]))`, prom.TrafficInbound(m, s, time.Minute))
	assert.Contains(t, prom.TrafficLatency(m, s, time.Minute), `rate(mesh_lat_bucket`+sel+`[1m])`)
}

func TestTrafficPodOf(t *testing.T) {
	m := prom.DefaultTrafficMetrics()
	uu := map[string]struct {
		labels map[string]string
		want   string
	}{
		"first wins":         {map[string]string{"pod": "a", "kubernetes_pod_name": "b", "pod_name": "c"}, "a"},
		"second":             {map[string]string{"kubernetes_pod_name": "b", "pod_name": "c"}, "b"},
		"blank is skipped":   {map[string]string{"pod": "", "pod_name": "c"}, "c"},
		"third":              {map[string]string{"pod_name": "c"}, "c"},
		"others are ignored": {map[string]string{"instance": "x"}, ""},
		"none":               {nil, ""},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, m.PodOf(u.labels))
		})
	}
	assert.Equal(t, "x", prom.TrafficMetrics{PodLabels: []string{"instance"}}.PodOf(map[string]string{"instance": "x", "pod": "a"}))
}
