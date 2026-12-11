// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	testPromNS  = "monitoring"
	testPromSvc = "http:prometheus:9090"
)

func nodeObj(name string) *unstructured.Unstructured {
	n := fakecluster.NewObject("v1", "Node", "", name)
	n.Object["status"] = map[string]any{
		"allocatable": map[string]any{"cpu": "4", "memory": "8Gi"},
		"capacity":    map[string]any{"cpu": "4", "memory": "8Gi"},
	}

	return n
}

// promNodes answers the node queries with a node n1 using cores cores.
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

// bindProm sources the contexts from Prometheus. The ones in noFallback have
// no metrics-server to fall back on.
func bindProm(a *App, ctxs, noFallback []string) {
	m := &config.Metrics{
		Sources: map[string]*config.MetricsSource{
			"p":  {Service: &config.PromService{Namespace: testPromNS, Name: "prometheus", Port: "9090", Scheme: "http"}, Matchers: `cluster="${context}"`},
			"pn": {Service: &config.PromService{Namespace: testPromNS, Name: "prometheus", Port: "9090", Scheme: "http"}, Matchers: `cluster="${context}"`, Fallback: "none"},
		},
		Contexts: map[string]*data.MetricsBinding{},
	}
	for _, c := range ctxs {
		m.Contexts[c] = &data.MetricsBinding{Source: "p"}
	}
	for _, c := range noFallback {
		m.Contexts[c] = &data.MetricsBinding{Source: "pn"}
	}
	a.Config.K9s.Metrics = m
	a.applyMetricsSpecs()
}

func fleetHeaderOf(t *testing.T, a *App) (*ClusterInfo, *metaListener) {
	t.Helper()

	a.Config.K9s.SkipLatestRevCheck = true
	l := new(metaListener)
	a.clusterModel.AddListener(l)
	a.clusterModel.SetFleetSource(a.fleetView)
	a.clusterModel.SetFleetFetchTimeout(5 * time.Second)
	ci := NewClusterInfo(a)
	ci.Init()

	return ci, l
}

func TestFleetHeaderCountsEveryKindOfSource(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	a := e.app
	for _, n := range []string{"alpha", "beta", "gamma"} {
		e.clusters[n].Add(nodeObj("n1"))
	}
	// alpha: Prometheus. beta: metrics-server. gamma: Prometheus that fails.
	e.clusters["alpha"].SetPrometheus(testPromNS, testPromSvc, promNodes(2))
	e.clusters["beta"].EnableMetricsServer()
	e.clusters["beta"].SetNodeMetrics("n1", 1000, 2<<30)
	e.clusters["gamma"].SetPrometheus(testPromNS, testPromSvc, promFails)
	bindProm(a, []string{"alpha"}, []string{"gamma"})
	e.dial(t)
	ci, l := fleetHeaderOf(t, a)

	// The informers of the nodes take a moment to know the nodes.
	eventually(t, "the load of the fleet", func() bool {
		a.clusterModel.Refresh()
		m := l.get()

		return m != nil && m.Cpu == 37
	})
	meta := l.get()
	require.NotNil(t, meta.Fleet)
	f := meta.Fleet

	assert.Equal(t, 2, f.Measured, "gamma is not measured")
	assert.Equal(t, 37, meta.Cpu, "(2000+1000)/(4000+4000): gamma is on neither side")
	assert.Equal(t, 25, meta.Mem, "(2Gi+2Gi)/(8Gi+8Gi)")
	assert.Equal(t, "prom 1 · ms 1 · failed 1 (gamma)", f.MetricsSummary())
	assert.Equal(t, client.MetricsFailed, f.MetricsWorst())
	gamma := f.Members[2].Metrics
	assert.Equal(t, client.MetricsFailed, gamma.State)
	assert.Contains(t, gamma.Err, "forbidden")
	assert.Contains(t, gamma.Err, `"gamma"`, "the error names the cluster")

	prev, _ := singleMeta()
	ci.render(prev, meta)
	got := texts(ci)
	require.Len(t, got, 6, "fleet, current context, k9s, cpu, mem, metrics")
	assert.Contains(t, got[3], "37%")
	assert.Contains(t, got[3], "(2/3)", "how many members the figure is about")
	assert.Contains(t, got[4], "(2/3)")
	assert.Equal(t, "Metrics:|[orangered::b]prom 1 · ms 1 · failed 1 (gamma)[-::-]", got[5])
}

func TestFleetHeaderHasNoMetricsRowWithoutConfiguration(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	a := e.app
	e.dial(t)
	ci, l := fleetHeaderOf(t, a)

	a.clusterModel.Refresh()
	meta := l.get()
	prev, _ := singleMeta()
	ci.render(prev, meta)

	assert.Empty(t, meta.Fleet.MetricsSummary())
	assert.Len(t, texts(ci), 5)
	assert.Equal(t, model.MetricsInfo{Known: true}, meta.Fleet.Members[0].Metrics)
}

func TestMetricsFlashFiresOncePerTransition(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	a := e.app
	ci := NewClusterInfo(a)
	ci.Init()
	state := func(s client.MetricsState, err string) *model.FleetMeta {
		return &model.FleetMeta{Members: []model.FleetMember{
			{Name: "alpha", Health: fleet.Ready, Metrics: model.MetricsInfo{Known: true, Custom: true, Kind: client.PrometheusKind, State: s, Err: err, Source: "prometheus monitoring/http:prometheus:9090"}},
			{Name: "beta", Health: fleet.Ready, Metrics: model.MetricsInfo{Known: true}},
		}}
	}
	count := func() int { return len(e.flashes.matching("")) }
	prev, curr := singleMeta()
	render := func(f *model.FleetMeta) {
		c := *curr
		c.Fleet = f
		ci.render(prev, &c)
	}

	render(state(client.MetricsOK, ""))
	assert.Zero(t, count(), "a source that is fine says nothing")
	render(state(client.MetricsOK, ""))
	assert.Zero(t, count())

	boom := `metrics source thanos on "alpha": forbidden: get services/proxy in monitoring`
	render(state(client.MetricsFailed, boom))
	require.Eventually(t, func() bool { return count() == 1 }, 2*time.Second, 5*time.Millisecond)
	f := e.flashes.matching("")[0]
	assert.Equal(t, model.FlashErr, f.level)
	assert.Equal(t, "Metrics failed: "+boom, f.text)

	for range 3 {
		render(state(client.MetricsFailed, boom))
	}
	assert.Equal(t, 1, count(), "the same state is not told again")

	render(state(client.MetricsFallback, boom))
	require.Eventually(t, func() bool { return count() == 2 }, 2*time.Second, 5*time.Millisecond)
	f = e.flashes.matching("")[1]
	assert.Equal(t, model.FlashWarn, f.level)
	assert.Equal(t, "Metrics: "+boom+". Using metrics-server", f.text)

	render(state(client.MetricsOK, ""))
	require.Eventually(t, func() bool { return count() == 3 }, 2*time.Second, 5*time.Millisecond)
	f = e.flashes.matching("")[2]
	assert.Equal(t, model.FlashInfo, f.level)
	assert.Contains(t, f.text, "back")
}

func TestMetricsFlashOfSeveralMembersIsOne(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	ci := NewClusterInfo(e.app)
	ci.Init()
	info := func(s client.MetricsState) model.MetricsInfo {
		return model.MetricsInfo{Known: true, Custom: true, Kind: client.PrometheusKind, State: s}
	}
	f := &model.FleetMeta{Members: []model.FleetMember{
		{Name: "alpha", Health: fleet.Ready, Metrics: info(client.MetricsStale)},
		{Name: "beta", Health: fleet.Ready, Metrics: info(client.MetricsFailed)},
	}}
	prev, curr := singleMeta()
	curr.Fleet = f

	ci.render(prev, curr)

	require.Eventually(t, func() bool { return len(e.flashes.matching("")) == 1 }, 2*time.Second, 5*time.Millisecond)
	got := e.flashes.matching("")[0]
	assert.Equal(t, model.FlashErr, got.level, "the worst one")
	assert.Equal(t, "Metrics: alpha stale, beta failed", got.text)
}

func TestSingleClusterHeaderTellsTheSource(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	a := e.app
	bindProm(a, []string{"alpha"}, nil)
	ci := NewClusterInfo(a)
	ci.Init()
	info := func(s client.MetricsState, unread bool) model.MetricsInfo {
		return model.MetricsInfo{Custom: true, Kind: client.PrometheusKind, State: s, Unread: unread}
	}
	row := func(m model.MetricsInfo) (cpu, mem string) {
		prev, curr := singleMeta()
		curr.Metrics = m
		ci.render(prev, curr)
		got := texts(ci)

		return got[5], got[6]
	}

	cpu, mem := row(info(client.MetricsOK, false))
	assert.Contains(t, cpu, "12%")
	assert.True(t, strings.HasSuffix(cpu, " [::d]·prom[-::-]"), cpu)
	assert.Contains(t, mem, "·prom")

	cpu, _ = row(info(client.MetricsStale, false))
	assert.Contains(t, cpu, "12%")
	assert.Contains(t, cpu, "·prom stale")

	cpu, _ = row(model.MetricsInfo{Custom: true, Kind: client.PrometheusKind, State: client.MetricsFallback})
	assert.Contains(t, cpu, "12%", "metrics-server numbers are right")
	assert.Contains(t, cpu, "·ms fallback")

	cpu, mem = row(info(client.MetricsFailed, true))
	assert.NotContains(t, cpu, "12%", "a failed source shows no number")
	assert.Contains(t, cpu, "n/a")
	assert.Contains(t, cpu, "·prom ✗")
	assert.NotContains(t, mem, "18%")
	assert.Contains(t, mem, "n/a")

	cpu, _ = row(info(client.MetricsOK, true))
	assert.Contains(t, cpu, "n/a", "nothing read yet")
}

func TestSingleClusterHeaderWithTheDefaultSourceIsAsBefore(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	ci := NewClusterInfo(e.app)
	ci.Init()
	prev, curr := singleMeta()

	ci.render(prev, curr)

	got := texts(ci)
	require.Len(t, got, 7)
	assert.NotContains(t, got[5], "·")
	assert.NotContains(t, got[6], "·")
}

func TestFleetHeaderMarksStaleFigures(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	ci := NewClusterInfo(e.app)
	ci.Init()
	prev, curr := singleMeta()
	curr.Fleet = &model.FleetMeta{
		Measured: 2,
		Members: []model.FleetMember{
			{Name: "alpha", Health: fleet.Ready, Metrics: model.MetricsInfo{Known: true, Custom: true, Kind: client.PrometheusKind, State: client.MetricsStale}},
			{Name: "beta", Health: fleet.Ready, Metrics: model.MetricsInfo{Known: true}},
		},
	}

	ci.render(prev, curr)

	got := texts(ci)
	assert.Contains(t, got[3], "stale")
	assert.Contains(t, got[4], "stale")
	assert.Equal(t, "Metrics:|["+degradedColor+"::b]ms 1 · stale 1 (alpha)[-::-]", got[5])
}

func TestMetricsSummary(t *testing.T) {
	mem := func(name string, s client.MetricsState, unread bool) model.FleetMember {
		return model.FleetMember{Name: name, Health: fleet.Ready, Metrics: model.MetricsInfo{Known: true, Custom: true, Kind: client.PrometheusKind, State: s, Unread: unread}}
	}
	ms := model.FleetMember{Name: "m", Health: fleet.Ready, Metrics: model.MetricsInfo{Known: true}}
	uu := map[string]struct {
		members []model.FleetMember
		want    string
	}{
		"none":         {members: []model.FleetMember{ms, ms}, want: ""},
		"unmeasured":   {members: []model.FleetMember{{Name: "x", Health: fleet.Failed}}, want: ""},
		"all fine":     {members: []model.FleetMember{mem("a", client.MetricsOK, false), mem("b", client.MetricsOK, false), ms}, want: "prom 2 · ms 1"},
		"one failed":   {members: []model.FleetMember{mem("a", client.MetricsOK, false), mem("c", client.MetricsFailed, true)}, want: "prom 1 · failed 1 (c)"},
		"pending":      {members: []model.FleetMember{mem("a", client.MetricsOK, true)}, want: "pending 1 (a)"},
		"fallback":     {members: []model.FleetMember{mem("a", client.MetricsFallback, false), ms}, want: "ms 1 · fallback 1 (a)"},
		"three failed": {members: []model.FleetMember{mem("a", client.MetricsFailed, true), mem("b", client.MetricsFailed, true), mem("c", client.MetricsFailed, true)}, want: "failed 3"},
	}
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			f := &model.FleetMeta{Members: u.members}
			assert.Equal(t, u.want, f.MetricsSummary())
		})
	}

	// A big fleet is still one short line.
	big := &model.FleetMeta{}
	for i := range 50 {
		s := client.MetricsOK
		if i%10 == 0 {
			s = client.MetricsFailed
		}
		big.Members = append(big.Members, mem(fmt.Sprintf("cluster-%d", i), s, s == client.MetricsFailed))
	}
	assert.Equal(t, "prom 45 · failed 5", big.MetricsSummary())
}

func TestSingleClusterHeaderOfAFailingSourceShowsNoNumber(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	a := e.app
	e.clusters["alpha"].Add(nodeObj("n1"))
	e.clusters["alpha"].SetPrometheus(testPromNS, testPromSvc, promFails)
	bindProm(a, nil, []string{"alpha"})
	ci, l := fleetHeaderOf(t, a)

	// The informer of the nodes takes a moment to know them: Prometheus is asked after.
	eventually(t, "the source to fail", func() bool {
		a.clusterModel.Refresh()
		m := l.get()

		return m != nil && m.Metrics.State == client.MetricsFailed
	})
	meta := l.get()

	require.NotNil(t, meta)
	assert.True(t, meta.Metrics.Custom)
	assert.True(t, meta.Metrics.Unread)
	assert.Equal(t, client.MetricsFailed, meta.Metrics.State)
	assert.Contains(t, meta.Metrics.Err, "forbidden")

	prev, _ := singleMeta()
	ci.render(prev, meta)
	got := texts(ci)
	assert.Contains(t, got[5], "n/a")
	assert.NotContains(t, got[5], "0%")
	assert.Contains(t, got[5], "·prom ✗")
	require.Eventually(t, func() bool { return len(e.flashes.matching("Metrics failed")) == 1 }, 2*time.Second, 5*time.Millisecond)
}
