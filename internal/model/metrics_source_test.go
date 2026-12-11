// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	promNS  = "monitoring"
	promSvc = "http:prometheus-operated:9090"
	proxy   = "/api/v1/namespaces/monitoring/services/"
)

// promSpec is a Prometheus behind the service proxy, scoped to the cluster.
func promSpec(cluster string, fallback bool) *client.MetricsSpec {
	return &client.MetricsSpec{
		Name:     "thanos",
		Kind:     client.PrometheusKind,
		Service:  &client.ServiceRef{Namespace: promNS, Name: "prometheus-operated", Port: "9090", Scheme: "http"},
		Matchers: fmt.Sprintf("cluster=%q", cluster),
		Fallback: fallback,
	}
}

// usage is what Prometheus knows of a pod or a node: cores and bytes.
type usage struct {
	cpu float64
	mem int64
}

// promAnswers answers the pod and node queries with what is given.
func promAnswers(pods, nodes map[string]usage) func(string) (int, string) {
	return func(q string) (int, string) {
		var ss []fakecluster.PromSample
		switch {
		case strings.Contains(q, "by (namespace, pod, container)"):
			for fqn, u := range pods {
				ns, name, _ := strings.Cut(fqn, "/")
				v := fmt.Sprint(u.cpu)
				if strings.Contains(q, "memory") {
					v = fmt.Sprint(u.mem)
				}
				ss = append(ss, fakecluster.PromSample{
					Labels: map[string]string{"namespace": ns, "pod": name, "container": "c"},
					Value:  v,
				})
			}
		case strings.Contains(q, "by (node)"):
			for n, u := range nodes {
				v := fmt.Sprint(u.cpu)
				if strings.Contains(q, "memory") {
					v = fmt.Sprint(u.mem)
				}
				ss = append(ss, fakecluster.PromSample{Labels: map[string]string{"node": n}, Value: v})
			}
		}

		return 200, fakecluster.PromVector(time.Now(), ss...)
	}
}

func promDown(code int) func(string) (int, string) {
	return func(string) (int, string) {
		return code, fakecluster.PromError("internal", "the backend is down")
	}
}

// node returns a node with 4 cores and 8Gi to give away.
func node(name string) *unstructured.Unstructured {
	n := fakecluster.NewObject("v1", "Node", "", name)
	n.Object["status"] = map[string]any{
		"allocatable": map[string]any{"cpu": "4", "memory": "8Gi"},
		"capacity":    map[string]any{"cpu": "4", "memory": "8Gi"},
	}

	return n
}

type mxEnv struct {
	fl *fleet.Fleet
	cc map[string]*fakecluster.Cluster
}

// newMxEnv dials one cluster per name, each with a node n1 and the pods
// default/a and default/b. specs says how their metrics are served.
//
// setup prepares the clusters before they are dialed: what a connection finds
// out about a cluster's API is not asked again.
func newMxEnv(t *testing.T, specs map[string]*client.MetricsSpec, setup func(map[string]*fakecluster.Cluster), names ...string) *mxEnv {
	t.Helper()

	e := &mxEnv{cc: make(map[string]*fakecluster.Cluster, len(names))}
	cc := make([]*fakecluster.Cluster, len(names))
	for i, n := range names {
		cc[i] = fakecluster.New(t, fakecluster.Options{Name: n})
		cc[i].Add(node("n1"), readyPod("a"), readyPod("b"))
		e.cc[n] = cc[i]
	}
	if setup != nil {
		setup(e.cc)
	}
	kc := fakecluster.Kubeconfig(t, cc...)
	e.fl = fleet.New(fakecluster.Config(t, kc, names[0]), fleet.Options{
		MetricsFor: func(ctx string) *client.MetricsSpec { return specs[ctx] },
	})
	t.Cleanup(e.fl.Close)
	require.NoError(t, e.fl.Dial(context.Background(), names...))
	for _, s := range e.fl.Sessions() {
		s.Factory().Start(client.BlankNamespace)
		require.NoError(t, s.Meta().LoadResources(s.Factory()))
	}

	return e
}

func (e *mxEnv) ctx() context.Context {
	ctx := context.WithValue(context.Background(), internal.KeyFleet, e.fl)
	ctx = context.WithValue(ctx, internal.KeyFactory, e.fl.DefaultSession().Factory())
	ctx = context.WithValue(ctx, internal.KeyFields, "")

	return context.WithValue(ctx, internal.KeyWithMetrics, true)
}

func (e *mxEnv) conn() client.Connection {
	s, _ := e.fl.Get(fleet.ClusterName("east"))

	return s.Conn()
}

// cells reads the given columns of every row, by row name.
func (e *mxEnv) cells(t *testing.T, gvr *client.GVR, cols ...string) map[string][]string {
	t.Helper()

	ta := model.NewTable(gvr)
	ta.SetNamespace(client.NamespaceAll)
	ta.SetFanoutTimings(5*time.Second, 10*time.Second)
	ctx := e.ctx()
	want := 2
	if gvr == client.NodeGVR {
		want = 1
	}
	require.Eventually(t, func() bool { return ta.Refresh(ctx) == nil && ta.RowCount() == want*len(e.cc) }, 10*time.Second, 20*time.Millisecond)

	td := ta.Peek()
	h := td.Header()
	idx := make([]int, len(cols))
	for i, c := range cols {
		var ok bool
		idx[i], ok = h.IndexOf(c, true)
		require.True(t, ok, c)
	}
	name, ok := h.IndexOf("NAME", true)
	require.True(t, ok)
	out := make(map[string][]string)
	td.RowsRange(func(_ int, re model1.RowEvent) bool {
		cc := make([]string, len(idx))
		for i, j := range idx {
			cc[i] = re.Row.Fields[j]
		}
		key := re.Row.Fields[name]
		if re.Row.Cluster != "" {
			key = re.Row.Cluster + "/" + key
		}
		out[key] = cc

		return true
	})

	return out
}

func TestPodsAndNodesTablesShowPrometheusUsage(t *testing.T) {
	e := newMxEnv(t, map[string]*client.MetricsSpec{"east": promSpec("east", true)}, func(cc map[string]*fakecluster.Cluster) {
		cc["east"].SetPrometheus(promNS, promSvc, promAnswers(
			map[string]usage{"default/a": {0.25, 3 << 20}},
			map[string]usage{"n1": {2, 4 << 30}},
		))
	}, "east")

	pods := e.cells(t, client.PodGVR, "CPU", "MEM", "%CPU/R", "%MEM/L")
	assert.Equal(t, []string{"250", "3"}, pods["a"][:2])
	assert.Equal(t, []string{"n/a", "n/a", "n/a", "n/a"}, pods["b"], "no sample is not zero")

	nodes := e.cells(t, client.NodeGVR, "CPU", "MEM", "%CPU", "%MEM")
	assert.Equal(t, []string{"2000", "4096", "50", "50"}, nodes["n1"])
	assert.Equal(t, client.MetricsOK, client.DialMetrics(e.conn()).Status().State)
}

func TestTablesFallBackToMetricsServer(t *testing.T) {
	e := newMxEnv(t, map[string]*client.MetricsSpec{"east": promSpec("east", true)}, func(cc map[string]*fakecluster.Cluster) {
		cc["east"].EnableMetricsServer()
		cc["east"].SetPodMetrics("default", "a", map[string]int64{"c": 100}, map[string]int64{"c": 5 << 20})
		cc["east"].SetNodeMetrics("n1", 1000, 2<<30)
		cc["east"].SetPrometheus(promNS, promSvc, promDown(500))
	}, "east")

	pods := e.cells(t, client.PodGVR, "CPU", "MEM")
	assert.Equal(t, []string{"100", "5"}, pods["a"], "what metrics-server says")
	assert.Equal(t, []string{"n/a", "n/a"}, pods["b"])

	nodes := e.cells(t, client.NodeGVR, "CPU", "%CPU")
	assert.Equal(t, []string{"1000", "25"}, nodes["n1"])

	st := client.DialMetrics(e.conn()).Status()
	assert.Equal(t, client.MetricsFallback, st.State)
	assert.Equal(t, "ms fallback", st.Short(), "labeled, never passed off as Prometheus")
	require.Error(t, st.Err)
	assert.Contains(t, st.Err.Error(), "the backend is down")
}

func TestTablesWithAFailedSourceShowNothingInsteadOfZero(t *testing.T) {
	e := newMxEnv(t, map[string]*client.MetricsSpec{"east": promSpec("east", false)}, func(cc map[string]*fakecluster.Cluster) {
		cc["east"].EnableMetricsServer()
		cc["east"].SetPodMetrics("default", "a", map[string]int64{"c": 100}, map[string]int64{"c": 5 << 20})
		cc["east"].SetPrometheus(promNS, promSvc, promDown(500))
	}, "east")

	pods := e.cells(t, client.PodGVR, "CPU", "MEM", "%CPU/R")
	assert.Equal(t, []string{"n/a", "n/a", "n/a"}, pods["a"], "no fallback: metrics-server is not consulted")
	assert.Equal(t, []string{"n/a", "n/a", "n/a"}, pods["b"])
	nodes := e.cells(t, client.NodeGVR, "CPU", "%MEM")
	assert.Equal(t, []string{"n/a", "n/a"}, nodes["n1"])

	st := client.DialMetrics(e.conn()).Status()
	assert.Equal(t, client.MetricsFailed, st.State)
	assert.Equal(t, "prom ✗", st.Short())
}

func TestDefaultSourceShowsZeroAsBefore(t *testing.T) {
	e := newMxEnv(t, nil, func(cc map[string]*fakecluster.Cluster) {
		cc["east"].EnableMetricsServer()
		cc["east"].SetPodMetrics("default", "a", map[string]int64{"c": 100}, map[string]int64{"c": 5 << 20})
	}, "east")

	pods := e.cells(t, client.PodGVR, "CPU", "MEM")
	assert.Equal(t, []string{"100", "5"}, pods["a"])
	assert.Equal(t, []string{"0", "0"}, pods["b"], "metrics-server rows are what they were")
	assert.Zero(t, e.cc["east"].RequestCount(proxy), "no Prometheus is asked for")
	assert.True(t, client.DialMetrics(e.conn()).Status().Default)
}

func TestPulseSumsAPrometheusOnlyMember(t *testing.T) {
	specs := map[string]*client.MetricsSpec{"prom": promSpec("prom", true)}
	e := newMxEnv(t, specs, func(cc map[string]*fakecluster.Cluster) {
		cc["prom"].SetPrometheus(promNS, promSvc, promAnswers(nil, map[string]usage{"n1": {1, 2 << 30}}))
		cc["ms"].EnableMetricsServer()
		cc["ms"].SetNodeMetrics("n1", 3000, 4<<30)
	}, "prom", "ms", "none")

	p := model.NewPulse(client.PuGVR)
	p.SetNamespace(client.NamespaceAll)
	p.SetFleetTimings(0, nil)
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), internal.KeyFleet, e.fl))
	defer cancel()
	hc, mc, cc, err := p.Watch(ctx)
	require.NoError(t, err)
	// The rounds that follow the first are only got to if all of it is read.
	// What they told is kept to say, should the sum never come, why not.
	var (
		mx   sync.Mutex
		seen []string
	)
	note := func(format string, args ...any) {
		mx.Lock()
		defer mx.Unlock()
		seen = append(seen, fmt.Sprintf(format, args...))
	}
	go func() {
		for range hc {
		}
	}()
	go func() {
		for ss := range cc {
			for _, st := range ss {
				note("%s: state %v, err %v", st.Cluster, st.State, st.Err)
			}
		}
	}()

	// A member that has not answered yet is not in the sum: the rounds are
	// read until all of them are.
	deadline := time.After(10 * time.Second)
	for {
		select {
		case s := <-mc:
			require.NotEmpty(t, s)
			v := s[0].Value
			if v.CurrentCPU != 4000 {
				note("load: cpu %d of %d, tags %v", v.CurrentCPU, v.AllocatableCPU, s[0].Tags)

				continue
			}
			assert.Equal(t, int64(8000), v.AllocatableCPU, "prom and metrics-server members, not the one without metrics")
			assert.Equal(t, int64(6*1024), v.CurrentMEM)

			return
		case <-deadline:
			mx.Lock()
			told := strings.Join(seen, "\n")
			mx.Unlock()
			require.FailNow(t, "no series sums the prom and the metrics-server members", "seen:\n%s", told)
		}
	}
}
