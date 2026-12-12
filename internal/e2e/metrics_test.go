// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"fmt"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const mxPromSvc = "http:prometheus:9090"

// metricsConfig binds the contexts to Prometheus: pn has no metrics-server to
// fall back on, p has. A short ttl lets an answer go stale within a test.
func metricsConfig(bindings string) string {
	return `k9s:
  skipLatestRevCheck: true
  refreshRate: 2
  maxConnRetry: 1
  metrics:
    sources:
      p:
        service: {namespace: monitoring, name: prometheus, port: 9090, scheme: http}
        matchers: 'cluster="${context}"'
        ttl: 1s
        staleAfter: 60s
      pn:
        service: {namespace: monitoring, name: prometheus, port: 9090, scheme: http}
        matchers: 'cluster="${context}"'
        ttl: 1s
        staleAfter: 60s
        fallback: none
    contexts:
` + bindings
}

func nodeWithCapacity(name string) *unstructured.Unstructured {
	n := fakecluster.NewObject("v1", "Node", "", name)
	n.Object["status"] = map[string]any{
		"allocatable": map[string]any{"cpu": "4", "memory": "8Gi"},
		"capacity":    map[string]any{"cpu": "4", "memory": "8Gi"},
	}

	return n
}

// promNodes answers the node queries as a Prometheus where node n1 uses cores
// cores and cores GiB.
func promNodes(cores int) func(string) (int, string) {
	return func(q string) (int, string) {
		var ss []fakecluster.PromSample
		if strings.Contains(q, "by (node)") {
			v := fmt.Sprint(cores)
			if strings.Contains(q, "memory") {
				v = fmt.Sprint(int64(cores) << 30)
			}
			ss = append(ss, fakecluster.PromSample{Labels: map[string]string{"node": "n1"}, Value: v})
		}

		return 200, fakecluster.PromVector(time.Now(), ss...)
	}
}

func promFails(string) (status int, body string) {
	return 403, fakecluster.PromError("forbidden", "get services/proxy is forbidden")
}

// A fleet whose members read their metrics from different places says how
// many of each in a Metrics row, and names the one that failed.
func TestFleetHeaderWithMetricsSources(t *testing.T) {
	t.Parallel()

	h := startFleet(t, e2e.Options{
		Config: metricsConfig("      alpha: {source: p}\n      charlie: {source: pn}\n"),
		Seed: func(name string, c *fakecluster.Cluster) {
			seedWorkloads(name, c)
			c.Add(nodeWithCapacity("n1"))
			switch name {
			case "alpha":
				c.SetPrometheus(promNS, mxPromSvc, promNodes(2))
			case "bravo":
				c.EnableMetricsServer()
				c.SetNodeMetrics("n1", 1000, 2<<30)
			default:
				c.SetPrometheus(promNS, mxPromSvc, promFails)
			}
		},
	})
	allReady(h)

	// The figures settle once every node is known: the arrow of a change is gone.
	h.WaitFor(regexp.MustCompile(`CPU: +37% \(2/3\)`))
	s := h.WaitFor("Metrics:")
	assert.Contains(t, s, "prom 1")
	assert.Contains(t, s, "ms 1")
	assert.Contains(t, s, "failed 1 (charlie)")
	h.Golden("fleet_metrics_200x50")
}

// A single cluster says where its figures come from, and when they should not
// be trusted.
func TestSingleClusterHeaderWithMetricsSource(t *testing.T) {
	t.Parallel()

	var fail atomic.Bool
	answer := func(q string) (int, string) {
		if fail.Load() {
			return promFails(q)
		}

		return promNodes(2)(q)
	}
	for _, tc := range []struct {
		name, binding string
		msServer      bool
		want          string
	}{
		{"ok", "p", false, "·prom"},
		{"fallback", "p", true, "·ms fallback"},
		{"failed", "pn", false, "n/a ·prom ✗"},
		{"stale", "p", false, "·prom stale"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fail.Store(tc.name == "fallback" || tc.name == "failed")
			h := e2e.Start(t, e2e.Options{
				Args:   []string{"--context", "alpha"},
				Config: metricsConfig("      alpha: {source: " + tc.binding + "}\n"),
				Seed: func(name string, c *fakecluster.Cluster) {
					seedWorkloads(name, c)
					c.Add(nodeWithCapacity("n1"))
					c.SetPrometheus(promNS, mxPromSvc, answer)
					if tc.msServer {
						c.EnableMetricsServer()
						c.SetNodeMetrics("n1", 1000, 2<<30)
					}
				},
			})
			h.WaitFor("CPU:")
			if tc.name == "stale" {
				// An answer that was good, and is not any more, is served as stale.
				h.WaitFor("50% ·prom")
				fail.Store(true)
			}
			s := h.WaitFor(tc.want)
			assert.NotRegexp(t, `(?m)^ Metrics:`, s, "the row of sources is for fleets")
			if tc.name == "ok" {
				h.Golden("single_metrics_200x50")
			}
		})
	}
}
