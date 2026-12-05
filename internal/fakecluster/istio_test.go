// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newExporter() *fakecluster.IstioExporter {
	return &fakecluster.IstioExporter{
		Sel:      prom.TrafficSel{Namespace: "bookinfo", Service: "reviews", MeshID: "alpha", Matchers: `cluster="alpha"`},
		M:        prom.DefaultTrafficMetrics(),
		Window:   time.Minute,
		Lookback: time.Hour,
		Present:  true,
		Inbound:  map[string]float64{"beta": 2.5, "alpha": 10},
		Errors:   map[string]float64{"alpha": 0.5},
		Pods:     map[string]float64{"reviews-b": 4, "reviews-a": 8.5},
		P50:      12,
		P99:      88.5,
	}
}

func answer(t *testing.T, e *fakecluster.IstioExporter, q string) prom.Vector {
	t.Helper()

	code, body := e.Answer(q)
	require.Equal(t, http.StatusOK, code, body)
	vec, _, err := prom.Parse([]byte(body))
	require.NoError(t, err)

	return vec
}

func byLabel(vec prom.Vector, label string) map[string]float64 {
	m := map[string]float64{}
	for i := range vec {
		m[vec[i].Labels[label]] = vec[i].Value
	}

	return m
}

func TestIstioExporterAnswersTheBuilders(t *testing.T) {
	e := newExporter()
	ps := func(q string) prom.Vector { return answer(t, e, q) }

	assert.Len(t, ps(prom.TrafficPresent(e.M, e.Sel, e.Lookback)), 1)
	assert.Equal(t, map[string]float64{"alpha": 10, "beta": 2.5}, byLabel(ps(prom.TrafficInbound(e.M, e.Sel, e.Window)), "source_cluster"))
	assert.Equal(t, map[string]float64{"alpha": 0.5}, byLabel(ps(prom.TrafficErrors(e.M, e.Sel, e.Window)), "source_cluster"))

	pods := ps(prom.TrafficPods(e.M, e.Sel, e.Window))
	assert.Equal(t, map[string]float64{"reviews-a": 8.5, "reviews-b": 4}, byLabel(pods, "pod"))
	for i := range pods {
		assert.Equal(t, pods[i].Labels["pod"], e.M.PodOf(pods[i].Labels))
	}

	assert.Equal(t, map[string]float64{"p50": 12, "p99": 88.5}, byLabel(ps(prom.TrafficLatency(e.M, e.Sel, e.Window)), "q"))
	assert.EqualValues(t, 5, e.Queries.Load())
}

func TestIstioExporterPodLabel(t *testing.T) {
	e := newExporter()
	e.M.PodLabels = []string{"kubernetes_pod_name", "pod"}

	pods := answer(t, e, prom.TrafficPods(e.M, e.Sel, e.Window))
	assert.Equal(t, map[string]float64{"reviews-a": 8.5, "reviews-b": 4}, byLabel(pods, "kubernetes_pod_name"))
}

func TestIstioExporterAbsentAndIdle(t *testing.T) {
	e := newExporter()
	e.Update(func(e *fakecluster.IstioExporter) {
		e.Present, e.Inbound, e.Pods = false, nil, nil
	})

	assert.Empty(t, answer(t, e, prom.TrafficPresent(e.M, e.Sel, e.Lookback)))
	assert.Empty(t, answer(t, e, prom.TrafficInbound(e.M, e.Sel, e.Window)))
	assert.Empty(t, answer(t, e, prom.TrafficPods(e.M, e.Sel, e.Window)))
}

func TestIstioExporterHousekeeping(t *testing.T) {
	e := newExporter()

	assert.Len(t, answer(t, e, "vector(1)"), 1)
	assert.InDelta(t, 1, answer(t, e, "count(count by (cluster) (up))")[0].Value, 0.001)
	e.MultiCluster = true
	assert.InDelta(t, 2, answer(t, e, "count(count by (cluster) (up))")[0].Value, 0.001)
	assert.Zero(t, e.Queries.Load(), "housekeeping is not counted")
}

func TestIstioExporterRefusesOtherQueries(t *testing.T) {
	e := newExporter()
	other := e.Sel
	other.Service = "ratings"
	uu := map[string]string{
		"unknown":        `up`,
		"other service":  prom.TrafficInbound(e.M, other, e.Window),
		"other window":   prom.TrafficInbound(e.M, e.Sel, 5*time.Minute),
		"other lookback": prom.TrafficPresent(e.M, e.Sel, time.Minute),
		"blank":          "",
	}
	for k, q := range uu {
		t.Run(k, func(t *testing.T) {
			code, body := e.Answer(q)
			assert.Equal(t, http.StatusBadRequest, code)
			_, _, err := prom.Parse([]byte(body))
			var apiErr *prom.APIError
			require.ErrorAs(t, err, &apiErr)
			assert.Equal(t, "bad_data", apiErr.Type)
		})
	}
}

// What is not the mesh's is for Others, and a mesh query that is not the one the
// builders make is refused all the same.
func TestIstioExporterOthersAnswerWhatIsNotTheMeshs(t *testing.T) {
	e := newExporter()
	e.Others = func(_ string) (int, string) {
		return http.StatusOK, fakecluster.PromVector(time.Now(), fakecluster.PromSample{Value: "1"})
	}

	code, _ := e.Answer(`sum(rate(container_cpu_usage_seconds_total[1m])) by (node)`)
	assert.Equal(t, http.StatusOK, code)

	other := e.Sel
	other.Service = "ratings"
	code, _ = e.Answer(prom.TrafficInbound(e.M, other, e.Window))
	assert.Equal(t, http.StatusBadRequest, code, "a changed builder can't hide behind Others")
}

func TestIstioExporterFailAndDelay(t *testing.T) {
	e := newExporter()
	e.Update(func(e *fakecluster.IstioExporter) {
		e.Fail, e.Delay = http.StatusServiceUnavailable, 30*time.Millisecond
	})

	start := time.Now()
	code, _ := e.Answer(prom.TrafficInbound(e.M, e.Sel, e.Window))
	assert.Equal(t, http.StatusServiceUnavailable, code)
	assert.GreaterOrEqual(t, time.Since(start), 30*time.Millisecond)
	assert.EqualValues(t, 1, e.Queries.Load())

	e.Update(func(e *fakecluster.IstioExporter) { e.Fail, e.Delay = 0, 0 })
	assert.Len(t, answer(t, e, prom.TrafficInbound(e.M, e.Sel, e.Window)), 2)
}
