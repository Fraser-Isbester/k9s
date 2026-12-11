// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	promNS   = "monitoring"
	promSvc  = "http:prometheus-operated:9090"
	proxyURL = "/api/v1/namespaces/monitoring/services/"
)

type promEnv struct {
	cluster *fakecluster.Cluster
	conn    *client.APIClient
	mx      *client.MetricsServer
	spec    *client.MetricsSpec
}

func (e *promEnv) proxyRequests() int {
	return e.cluster.RequestCount(proxyURL)
}

// newPromEnv returns a connection to a fake cluster whose Prometheus is behind
// the service proxy. Matchers are set, so that a refresh is 2 queries.
func newPromEnv(t *testing.T, withMS bool, tweak func(*client.MetricsSpec)) *promEnv {
	t.Helper()

	c := fakecluster.New(t, fakecluster.Options{Name: "c1"})
	if withMS {
		c.EnableMetricsServer()
	}
	spec := &client.MetricsSpec{
		Name:     "thanos",
		Kind:     client.PrometheusKind,
		Service:  &client.ServiceRef{Namespace: promNS, Name: "prometheus-operated", Port: "9090", Scheme: "http"},
		Matchers: `cluster="c1"`,
	}
	if tweak != nil {
		tweak(spec)
	}
	cfg := fakecluster.Config(t, fakecluster.Kubeconfig(t, c), "c1")
	cfg.SetMetricsSpec(spec)
	conn, err := client.NewConnection(cfg, slog.Default())
	require.NoError(t, err)

	return &promEnv{cluster: c, conn: conn, mx: client.DialMetrics(conn), spec: spec}
}

func vec(samples ...fakecluster.PromSample) string {
	return fakecluster.PromVector(time.Now(), samples...)
}

// podsProm answers the pod and node queries for n pods named p0..pn-1 of
// team-a, each with container c using 250m and 1Mi.
func podsProm(n int) func(string) (int, string) {
	return func(q string) (int, string) {
		var ss []fakecluster.PromSample
		switch {
		case q == "vector(1)", strings.HasPrefix(q, "count(count by (cluster)"):
			return 200, vec(fakecluster.PromSample{Value: "1"})
		case strings.Contains(q, "by (namespace, pod, container)"):
			v := "0.25"
			if strings.Contains(q, "memory") {
				v = "1048576"
			}
			for i := range n {
				ss = append(ss, fakecluster.PromSample{
					Labels: map[string]string{"namespace": "team-a", "pod": fmt.Sprintf("p%d", i), "container": "c"},
					Value:  v,
				})
			}
		case strings.Contains(q, "by (node)"):
			v := "2"
			if strings.Contains(q, "memory") {
				v = "4294967296"
			}
			ss = append(ss, fakecluster.PromSample{Labels: map[string]string{"node": "n1"}, Value: v})
		}

		return 200, vec(ss...)
	}
}

func TestPromPodsBatching(t *testing.T) {
	e := newPromEnv(t, false, nil)
	e.cluster.SetPrometheus(promNS, promSvc, podsProm(50))
	ctx := context.Background()

	pods, err := e.mx.FetchPodsMetrics(ctx, "team-a")
	require.NoError(t, err)
	require.Len(t, pods.Items, 50, "one entry per pod")
	assert.Equal(t, 2, e.proxyRequests(), "N pods are one query per metric")

	m, err := e.mx.FetchPodsMetricsMap(ctx, "team-a")
	require.NoError(t, err)
	assert.Equal(t, int64(250), m["team-a/p7"].Containers[0].Usage.Cpu().MilliValue())
	assert.Equal(t, int64(1<<20), m["team-a/p7"].Containers[0].Usage.Memory().Value())

	pmx, err := e.mx.FetchPodMetrics(ctx, "team-a/p9")
	require.NoError(t, err)
	assert.Equal(t, "p9", pmx.Name)
	cmx, err := e.mx.FetchContainersMetrics(ctx, "team-a/p9")
	require.NoError(t, err)
	assert.Contains(t, cmx, "c")

	assert.Equal(t, 2, e.proxyRequests(), "answers within the TTL are cached")
	st := e.mx.Status()
	assert.Equal(t, client.MetricsOK, st.State)
	assert.False(t, st.Default)
	assert.Equal(t, "prometheus monitoring/http:prometheus-operated:9090", st.Source)
	assert.Equal(t, "prom", st.Short())
}

func TestPromNodes(t *testing.T) {
	e := newPromEnv(t, false, nil)
	e.cluster.SetPrometheus(promNS, promSvc, podsProm(0))

	nodes, err := e.mx.FetchNodesMetrics(context.Background())
	require.NoError(t, err)
	require.Len(t, nodes.Items, 1)
	assert.Equal(t, "n1", nodes.Items[0].Name)
	assert.Equal(t, int64(2000), nodes.Items[0].Usage.Cpu().MilliValue())
	assert.Equal(t, int64(4<<30), nodes.Items[0].Usage.Memory().Value())
	assert.Equal(t, 2*time.Minute, nodes.Items[0].Window.Duration)
	assert.False(t, nodes.Items[0].Timestamp.IsZero())
	assert.Equal(t, 2, e.proxyRequests())
	assert.True(t, e.mx.CanReadNodes())

	nmx, err := e.mx.FetchNodeMetrics(context.Background(), "n1")
	require.NoError(t, err)
	assert.Equal(t, "n1", nmx.Name)
	_, err = e.mx.FetchNodeMetrics(context.Background(), "nope")
	assert.Error(t, err)
}

func TestPromQueriesAreNamespaced(t *testing.T) {
	e := newPromEnv(t, false, nil)
	var (
		mx   sync.Mutex
		seen []string
	)
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		mx.Lock()
		seen = append(seen, q)
		mx.Unlock()
		return 200, vec()
	})

	_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.NoError(t, err)
	_, err = e.mx.FetchPodsMetrics(context.Background(), client.NamespaceAll)
	require.NoError(t, err)

	mx.Lock()
	defer mx.Unlock()
	assert.ElementsMatch(t, []string{
		`max by (namespace, pod, container) (rate(container_cpu_usage_seconds_total{container!="",container!="POD",image!="",namespace="team-a",cluster="c1"}[2m]))`,
		`max by (namespace, pod, container) (container_memory_working_set_bytes{container!="",container!="POD",image!="",namespace="team-a",cluster="c1"})`,
		`max by (namespace, pod, container) (rate(container_cpu_usage_seconds_total{container!="",container!="POD",image!="",cluster="c1"}[2m]))`,
		`max by (namespace, pod, container) (container_memory_working_set_bytes{container!="",container!="POD",image!="",cluster="c1"})`,
	}, seen)
}

func TestPromPartialDataIsNotShown(t *testing.T) {
	e := newPromEnv(t, false, nil)
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		lbl := func(p, c string) map[string]string {
			return map[string]string{"namespace": "team-a", "pod": p, "container": c}
		}
		if strings.Contains(q, "memory") {
			return 200, vec(
				fakecluster.PromSample{Labels: lbl("full", "c"), Value: "10"},
				fakecluster.PromSample{Labels: lbl("nocpu", "c"), Value: "10"},
				fakecluster.PromSample{Labels: lbl("half", "a"), Value: "10"},
				fakecluster.PromSample{Labels: lbl("half", "b"), Value: "10"},
				fakecluster.PromSample{Labels: map[string]string{"pod": "nolabels"}, Value: "10"},
			)
		}

		return 200, vec(
			fakecluster.PromSample{Labels: lbl("full", "c"), Value: "0.5"},
			fakecluster.PromSample{Labels: lbl("half", "a"), Value: "0.5"},
			fakecluster.PromSample{Labels: lbl("nomem", "c"), Value: "0.5"},
			fakecluster.PromSample{Labels: lbl("nan", "c"), Value: "NaN"},
		)
	})

	pods, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.NoError(t, err)
	require.Len(t, pods.Items, 1)
	assert.Equal(t, "full", pods.Items[0].Name)
}

func TestPromSingleFlight(t *testing.T) {
	e := newPromEnv(t, false, nil)
	fn := podsProm(5)
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		time.Sleep(150 * time.Millisecond)
		return fn(q)
	})

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			pods, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
			if assert.NoError(t, err) {
				assert.Len(t, pods.Items, 5)
			}
		})
	}
	wg.Wait()

	assert.Equal(t, 2, e.proxyRequests(), "concurrent callers share the queries")
}

func TestPromCallerCancellationDoesNotFailOthers(t *testing.T) {
	e := newPromEnv(t, false, nil)
	fn := podsProm(3)
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		time.Sleep(150 * time.Millisecond)
		return fn(q)
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := e.mx.FetchPodsMetrics(ctx, "team-a")
		done <- err
	}()
	time.Sleep(30 * time.Millisecond)
	other := make(chan error, 1)
	go func() {
		_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
		other <- err
	}()
	time.Sleep(30 * time.Millisecond)
	cancel()

	require.Error(t, <-done)
	require.NoError(t, <-other)
	assert.Equal(t, 2, e.proxyRequests())
}

func TestPromStaleThenFailed(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.TTL, s.StaleAfter = 80*time.Millisecond, 500*time.Millisecond
	})
	var failing atomic.Bool
	fn := podsProm(2)
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		if failing.Load() {
			return 422, fakecluster.PromError("execution", "query timed out in expression evaluation")
		}
		return fn(q)
	})
	ctx := context.Background()

	_, err := e.mx.FetchPodsMetrics(ctx, "team-a")
	require.NoError(t, err)
	failing.Store(true)
	time.Sleep(120 * time.Millisecond)

	pods, err := e.mx.FetchPodsMetrics(ctx, "team-a")
	require.NoError(t, err, "the last good answer is served")
	assert.Len(t, pods.Items, 2)
	st := e.mx.Status()
	assert.Equal(t, client.MetricsStale, st.State)
	assert.Equal(t, "prom stale", st.Short())
	require.Error(t, st.Err)
	assert.Contains(t, st.Err.Error(), "query timed out")

	time.Sleep(600 * time.Millisecond)
	_, err = e.mx.FetchPodsMetrics(ctx, "team-a")
	require.Error(t, err, "nothing is served past StaleAfter")
	assert.Contains(t, err.Error(), "query timed out")
	st = e.mx.Status()
	assert.Equal(t, client.MetricsFailed, st.State)
	assert.Equal(t, "prom ✗", st.Short())

	failing.Store(false)
	time.Sleep(120 * time.Millisecond)
	_, err = e.mx.FetchPodsMetrics(ctx, "team-a")
	require.NoError(t, err)
	assert.Equal(t, client.MetricsOK, e.mx.Status().State)
}

func TestPromFailureIsNotRetriedEveryCall(t *testing.T) {
	e := newPromEnv(t, false, nil)
	e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) {
		return 500, "boom"
	})

	for range 5 {
		_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
		require.Error(t, err)
	}
	assert.Equal(t, 2, e.proxyRequests(), "a failing source is not hammered within the TTL")
}

func TestPromSlowSourceIsPending(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.Wait = 50 * time.Millisecond
	})
	fn := podsProm(2)
	e.cluster.SetPrometheus(promNS, promSvc, func(q string) (int, string) {
		time.Sleep(400 * time.Millisecond)
		return fn(q)
	})
	ctx := context.Background()

	start := time.Now()
	_, err := e.mx.FetchPodsMetrics(ctx, "team-a")
	require.ErrorIs(t, err, client.ErrMetricsPending)
	assert.Less(t, time.Since(start), 300*time.Millisecond, "a refresh is not held for a slow source")

	require.Eventually(t, func() bool {
		pods, err := e.mx.FetchPodsMetrics(ctx, "team-a")
		return err == nil && len(pods.Items) == 2
	}, 5*time.Second, 50*time.Millisecond, "the query went on and filled the cache")
	assert.Equal(t, 2, e.proxyRequests())
}

func TestPromWaitIsBoundedByContext(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.Wait = 5 * time.Second
	})
	e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) {
		time.Sleep(600 * time.Millisecond)
		return 200, vec()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := e.mx.FetchPodsMetrics(ctx, "team-a")
	require.ErrorIs(t, err, client.ErrMetricsPending)
	assert.Less(t, time.Since(start), 200*time.Millisecond, "at most half the time left")
}

func TestPromQueryTimeout(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.Timeout = 100 * time.Millisecond
	})
	e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) {
		time.Sleep(500 * time.Millisecond)
		return 200, vec()
	})

	start := time.Now()
	_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.Error(t, err)
	assert.Less(t, time.Since(start), 450*time.Millisecond)
	assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
}

func TestPromProxyErrors(t *testing.T) {
	uu := map[string]struct {
		setup func(*promEnv)
		e     string
	}{
		"forbidden": {
			func(e *promEnv) {
				e.cluster.SetPrometheus(promNS, promSvc, podsProm(1))
				e.cluster.Deny("get", "services/proxy")
			},
			"forbidden: get services/proxy in monitoring",
		},
		"no endpoints": {
			func(e *promEnv) { e.cluster.HandleProxy(promNS, promSvc, noEndpoints) },
			"service monitoring/prometheus-operated has no ready endpoints",
		},
		"no service": {
			func(*promEnv) {},
			"service monitoring/prometheus-operated not found",
		},
		"bad data": {
			func(e *promEnv) {
				e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) {
					return 400, fakecluster.PromError("bad_data", "invalid parameter \"query\": 1:1: parse error")
				})
			},
			`prometheus: bad_data: invalid parameter "query"`,
		},
		"upstream 500": {
			func(e *promEnv) {
				e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) { return 500, "internal error" })
			},
			"500",
		},
		"not prometheus": {
			func(e *promEnv) {
				e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) { return 200, "<html>login</html>" })
			},
			"unexpected response",
		},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			e := newPromEnv(t, false, nil)
			u.setup(e)

			_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
			require.Error(t, err)
			assert.Contains(t, err.Error(), u.e)
			assert.Contains(t, err.Error(), `metrics source thanos on "c1"`)
			st := e.mx.Status()
			assert.Equal(t, client.MetricsFailed, st.State)
			require.Error(t, st.Err)
			assert.Contains(t, st.Err.Error(), u.e)
		})
	}
}

func addNodeAndPods(e *promEnv) {
	e.cluster.SetPodMetrics("team-a", "ms-pod", map[string]int64{"c": 125}, map[string]int64{"c": 3 << 20})
	e.cluster.SetNodeMetrics("n1", 500, 1<<30)
}

func TestPromFallbackToMetricsServer(t *testing.T) {
	e := newPromEnv(t, true, func(s *client.MetricsSpec) { s.Fallback = true })
	addNodeAndPods(e)
	e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) {
		return 503, fakecluster.PromError("unavailable", "down")
	})
	ctx := context.Background()

	pods, err := e.mx.FetchPodsMetrics(ctx, "team-a")
	require.NoError(t, err)
	require.Len(t, pods.Items, 1)
	assert.Equal(t, "ms-pod", pods.Items[0].Name)
	assert.Equal(t, int64(125), pods.Items[0].Containers[0].Usage.Cpu().MilliValue())

	st := e.mx.Status()
	assert.Equal(t, client.MetricsFallback, st.State)
	assert.Equal(t, "ms fallback", st.Short())
	require.Error(t, st.Err)
	assert.Contains(t, st.Err.Error(), "down", "the cause stays visible")
	assert.False(t, st.Default)

	nodes, err := e.mx.FetchNodesMetrics(ctx)
	require.NoError(t, err)
	require.Len(t, nodes.Items, 1)
	assert.Equal(t, int64(500), nodes.Items[0].Usage.Cpu().MilliValue())
	assert.True(t, e.mx.HasMetrics())
}

func TestPromNoFallback(t *testing.T) {
	e := newPromEnv(t, true, func(s *client.MetricsSpec) { s.Fallback = false })
	addNodeAndPods(e)
	e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) { return 500, "boom" })

	_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.Error(t, err)
	assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
}

func TestPromFallbackWithoutMetricsServer(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) { s.Fallback = true })
	e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) { return 500, "boom" })

	_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.Error(t, err)
	assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
}

func TestPromFallbackAlsoFails(t *testing.T) {
	e := newPromEnv(t, true, func(s *client.MetricsSpec) { s.Fallback = true })
	e.cluster.Deny("list", "pods")
	e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) { return 500, "boom" })

	_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "500")
	assert.Contains(t, err.Error(), "metrics-server")
	assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
}

func TestPromMisconfiguration(t *testing.T) {
	uu := map[string]struct {
		tweak func(*client.MetricsSpec)
		e     string
	}{
		"config error": {func(s *client.MetricsSpec) { s.Err = errors.New(`unknown source "nope" for context "c1"`) }, `unknown source "nope"`},
		"both":         {func(s *client.MetricsSpec) { s.URL = "http://prom:9090" }, "not both"},
		"neither":      {func(s *client.MetricsSpec) { s.Service = nil }, "set a url or a service"},
		"bad matchers": {func(s *client.MetricsSpec) { s.Matchers = `cluster="a"}` }, "invalid matchers"},
		"bad url":      {func(s *client.MetricsSpec) { s.Service, s.URL = nil, "prom:9090" }, "invalid url"},
		"bad kind":     {func(s *client.MetricsSpec) { s.Kind = "influx" }, "unsupported metrics source type"},
		"bad service":  {func(s *client.MetricsSpec) { s.Service.Name = "" }, "namespace and a name"},
		"bad ca file":  {func(s *client.MetricsSpec) { s.Service, s.URL, s.CAFile = nil, "https://prom", "/nonexistent" }, "CA file"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			// The metrics-server is there and must not be used silently.
			e := newPromEnv(t, true, func(s *client.MetricsSpec) {
				s.Fallback = true
				u.tweak(s)
			})
			addNodeAndPods(e)

			_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
			require.Error(t, err)
			assert.Contains(t, err.Error(), u.e)
			assert.Contains(t, err.Error(), `metrics source thanos on "c1"`)
			assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
			assert.Zero(t, e.proxyRequests())
			assert.True(t, e.mx.HasMetrics(), "available, to fail visibly")

			_, err = e.mx.FetchNodesMetrics(context.Background())
			require.Error(t, err)
			_, err = e.mx.Query(context.Background(), "up")
			require.Error(t, err)
		})
	}
}

func TestPromSeriesFromSeveralClusters(t *testing.T) {
	uu := map[string]func(string) (int, string){
		"cluster count": func(q string) (int, string) {
			if strings.HasPrefix(q, "count(count by (cluster)") {
				return 200, vec(fakecluster.PromSample{Value: "3"})
			}
			return podsProm(2)(q)
		},
		"cluster label": func(string) (int, string) {
			return 200, vec(
				fakecluster.PromSample{Labels: map[string]string{"namespace": "a", "pod": "p", "container": "c", "cluster": "x"}, Value: "1"},
				fakecluster.PromSample{Labels: map[string]string{"namespace": "a", "pod": "p", "container": "c", "cluster": "y"}, Value: "1"},
			)
		},
	}

	for k, fn := range uu {
		t.Run(k, func(t *testing.T) {
			// No matchers, and a fallback that must not hide the problem.
			e := newPromEnv(t, true, func(s *client.MetricsSpec) {
				s.Matchers, s.Fallback = "", true
			})
			addNodeAndPods(e)
			e.cluster.SetPrometheus(promNS, promSvc, fn)

			_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
			require.Error(t, err)
			assert.Contains(t, err.Error(), "matchers required: series from several clusters")
			assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
		})
	}
}

func TestPromSingleClusterGuardCosts(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) { s.Matchers = "" })
	e.cluster.SetPrometheus(promNS, promSvc, podsProm(3))

	pods, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.NoError(t, err)
	assert.Len(t, pods.Items, 3)
	assert.Equal(t, 3, e.proxyRequests(), "two metrics and the cluster count")
}

func TestPromMatchersSkipTheGuard(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) { s.Matchers = `cluster="c1"` })
	e.cluster.SetPrometheus(promNS, promSvc, func(string) (int, string) {
		return 200, vec(
			fakecluster.PromSample{Labels: map[string]string{"namespace": "a", "pod": "p", "container": "c", "cluster": "x"}, Value: "1"},
			fakecluster.PromSample{Labels: map[string]string{"namespace": "b", "pod": "p", "container": "c", "cluster": "y"}, Value: "1"},
		)
	})

	pods, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.NoError(t, err)
	assert.Len(t, pods.Items, 2)
}

func TestNoSourceBehavesAsBefore(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "c1"})
	c.EnableMetricsServer()
	c.SetPodMetrics("team-a", "p1", map[string]int64{"c": 100}, map[string]int64{"c": 1 << 20})
	conn, err := client.NewConnection(fakecluster.Config(t, fakecluster.Kubeconfig(t, c), "c1"), slog.Default())
	require.NoError(t, err)
	m := client.DialMetrics(conn)

	st := m.Status()
	assert.True(t, st.Default)
	assert.Equal(t, client.MetricsOK, st.State)
	assert.Equal(t, client.MetricsServerKind, st.Kind)
	assert.Equal(t, "metrics-server", st.Source)
	assert.Equal(t, "ms", st.Short())
	assert.Nil(t, m.Spec())
	assert.True(t, m.HasMetrics())
	assert.True(t, conn.HasMetrics())
	assert.True(t, m.CanReadNodes())

	pods, err := m.FetchPodsMetrics(context.Background(), "team-a")
	require.NoError(t, err)
	require.Len(t, pods.Items, 1)
	assert.Equal(t, int64(100), pods.Items[0].Containers[0].Usage.Cpu().MilliValue())
	assert.Zero(t, c.RequestCount(proxyURL), "no proxy request is ever made")

	_, err = m.Query(context.Background(), "up")
	require.ErrorIs(t, err, client.ErrNoQuerySource)
	_, err = m.GPUDevices(context.Background())
	require.ErrorIs(t, err, client.ErrNoGPUSource)
	_, ok := m.GPUSpec()
	assert.False(t, ok)
}

func TestNoSourceWithoutMetricsServer(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "c1"})
	conn, err := client.NewConnection(fakecluster.Config(t, fakecluster.Kubeconfig(t, c), "c1"), slog.Default())
	require.NoError(t, err)

	assert.False(t, conn.HasMetrics())
	assert.False(t, client.DialMetrics(conn).CanReadNodes())
	_, err = client.DialMetrics(conn).FetchPodsMetrics(context.Background(), "team-a")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no metrics-server detected")
}

func TestPromSpecFollowsConfig(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "c1"})
	cfg := fakecluster.Config(t, fakecluster.Kubeconfig(t, c), "c1")
	conn, err := client.NewConnection(cfg, slog.Default())
	require.NoError(t, err)

	def := client.DialMetrics(conn)
	assert.Same(t, def, client.DialMetrics(conn))

	spec := &client.MetricsSpec{Kind: client.PrometheusKind, URL: "http://127.0.0.1:1"}
	cfg.SetMetricsSpec(spec)
	mx := client.DialMetrics(conn)
	assert.NotSame(t, def, mx)
	assert.Same(t, spec, mx.Spec())
	assert.Same(t, mx, client.DialMetrics(conn))

	cfg.SetMetricsSpec(nil)
	assert.Nil(t, client.DialMetrics(conn).Spec())
	assert.True(t, client.DialMetrics(conn).Status().Default)
}

func TestConfigForContextDropsMetricsSpec(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "c1"})
	cfg := fakecluster.Config(t, fakecluster.Kubeconfig(t, c), "c1")
	cfg.SetMetricsSpec(&client.MetricsSpec{Kind: client.PrometheusKind})

	other, err := cfg.ForContext("c1")
	require.NoError(t, err)
	assert.Nil(t, other.MetricsSpec())
	assert.NotNil(t, cfg.MetricsSpec())
}

func TestPromNilConnectionAndConfig(t *testing.T) {
	assert.NotPanics(t, func() {
		m := client.NewMetricsServer(nil)
		assert.False(t, m.HasMetrics())
		assert.True(t, m.Status().Default)
	})
	var cfg *client.Config
	assert.Nil(t, cfg.MetricsSpec())
}

func TestPromDiscovery(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.Name, s.Service, s.Fallback = "discover", nil, false
		s.Discover = true
		s.TTL = 50 * time.Millisecond
	})
	e.cluster.SetPrometheus(promNS, "http:prometheus-k8s:9090", podsProm(4))

	assert.Equal(t, "prometheus (discovering)", e.mx.Status().Source)
	pods, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.NoError(t, err)
	assert.Len(t, pods.Items, 4)
	assert.Equal(t, "prometheus (discovered monitoring/http:prometheus-k8s:9090)", e.mx.Status().Source)

	opr := e.cluster.RequestCount(proxyURL + "http:prometheus-operated:9090/")
	assert.Equal(t, 1, opr, "the first candidate was probed once, and skipped")
	assert.Zero(t, e.cluster.RequestCount(proxyURL+"http:kube-prometheus-stack-prometheus:9090/"), "the search stops at the first answer")

	time.Sleep(100 * time.Millisecond)
	_, err = e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.NoError(t, err)
	assert.Equal(t, opr, e.cluster.RequestCount(proxyURL+"http:prometheus-operated:9090/"), "the outcome is remembered")
}

func TestPromDiscoveryPrefersLabelledServices(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.Service, s.Discover, s.Fallback = nil, true, false
	})
	svc := fakecluster.NewObject("v1", "Service", "obs", "my-prom")
	svc.SetLabels(map[string]string{"app.kubernetes.io/name": "prometheus"})
	require.NoError(t, unstructured.SetNestedSlice(svc.Object, []any{
		map[string]any{"name": "web", "port": int64(9091)},
	}, "spec", "ports"))
	e.cluster.Add(svc)
	e.cluster.SetPrometheus("obs", "http:my-prom:9091", podsProm(1))

	_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.NoError(t, err)
	assert.Equal(t, "prometheus (discovered obs/http:my-prom:9091)", e.mx.Status().Source)
}

func TestPromDiscoveryNamesAForbiddenListing(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.Service, s.Discover, s.Fallback = nil, true, false
	})
	e.cluster.Forbid("services")

	_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")

	var de *client.DiscoveryError
	require.ErrorAs(t, err, &de)
	require.Error(t, de.Listing)
	assert.Contains(t, de.Error(), "list services forbidden")
}

func TestPromDiscoveryNamesTheCandidatesThatAreForbidden(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.Service, s.Discover, s.Fallback = nil, true, false
	})
	e.cluster.Deny("get", "services/proxy")

	_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")

	var de *client.DiscoveryError
	require.ErrorAs(t, err, &de)
	require.NoError(t, de.Listing)
	require.NotEmpty(t, de.Failed)
	assert.Equal(t, "forbidden", de.Failed[0].Cause)
	assert.Contains(t, de.Error(), "forbidden: monitoring/prometheus-operated, monitoring/prometheus-k8s +")
}

func TestPromDiscoveryFindsNothing(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.Service, s.Discover, s.Fallback = nil, true, false
		s.TTL = 50 * time.Millisecond
	})

	_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.Error(t, err)
	var de *client.DiscoveryError
	require.ErrorAs(t, err, &de)
	assert.Contains(t, err.Error(), "none of 11 services is a Prometheus")
	assert.Equal(t, client.MetricsFailed, e.mx.Status().State)
	n := e.proxyRequests()
	require.Positive(t, n)

	time.Sleep(100 * time.Millisecond)
	_, err = e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.Error(t, err)
	assert.Equal(t, n, e.proxyRequests(), "a negative outcome is remembered too")
}

func TestPromDiscoveryFallsBack(t *testing.T) {
	e := newPromEnv(t, true, func(s *client.MetricsSpec) {
		s.Service, s.Discover, s.Fallback = nil, true, true
	})
	addNodeAndPods(e)

	pods, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.NoError(t, err)
	require.Len(t, pods.Items, 1)
	assert.Equal(t, client.MetricsFallback, e.mx.Status().State)
}

func TestPromDiscoveryCombinedWithService(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) { s.Discover = true })

	_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "discover can't be combined")
}

func TestPromDiscoveryNamesAServiceWithNothingReady(t *testing.T) {
	e := newPromEnv(t, false, func(s *client.MetricsSpec) {
		s.Service, s.Discover, s.Fallback = nil, true, false
	})
	// The Service is there, with no endpoint behind it: the API server says 503.
	e.cluster.HandleProxy("monitoring", "http:prometheus-k8s:9090", noEndpoints)

	_, err := e.mx.FetchPodsMetrics(context.Background(), "team-a")

	var de *client.DiscoveryError
	require.ErrorAs(t, err, &de)
	assert.Contains(t, de.Error(), "no ready endpoints: monitoring/prometheus-k8s", "it is named, not counted as absent")
	assert.Contains(t, de.Error(), "10 not found")
}

// noEndpoints answers as the API server does for a Service that is there with
// no ready endpoint behind it.
var noEndpoints = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"ServiceUnavailable","code":503}`))
})
