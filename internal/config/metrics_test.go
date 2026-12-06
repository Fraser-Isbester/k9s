// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
	"k8s.io/cli-runtime/pkg/genericclioptions"
)

func metricsConfig(t *testing.T, y string) *config.Config {
	t.Helper()
	cfg := mock.NewMockConfig(t)
	var m struct {
		K9s struct {
			Metrics *config.Metrics          `yaml:"metrics"`
			Fleets  map[string]*config.Fleet `yaml:"fleets"`
		} `yaml:"k9s"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(y), &m))
	cfg.K9s.Metrics, cfg.K9s.Fleets = m.K9s.Metrics, m.K9s.Fleets

	return cfg
}

const metricsYAML = `
k9s:
  metrics:
    sources:
      thanos:
        service: {namespace: monitoring, name: thanos-query, port: 9090}
        matchers: 'cluster="${context}"'
        rateWindow: 4m
      direct:
        url: https://prom.example.com
        fallback: none
        timeout: 2s
        profile: resource
    contexts:
      ct-1-2: {source: direct, matchers: 'cluster="x-${cluster}"'}
      ct-1-3: {source: metrics-server}
  fleets:
    f:
      contexts: [ct-1-1, ct-1-2]
      metrics: {source: thanos}
`

func TestMetricsSpecForNothingConfigured(t *testing.T) {
	cfg := mock.NewMockConfig(t)

	assert.Nil(t, cfg.K9s.MetricsSpecFor("ct-1-1", ""))
	assert.Nil(t, cfg.K9s.MetricsSpecFor("ct-1-2", "any"))
}

func TestMetricsSpecForResolutionOrder(t *testing.T) {
	cfg := metricsConfig(t, metricsYAML)

	// The context's own file wins over everything.
	cl, ct := "cl-1", "ct-1-2"
	ks := mock.NewMockKubeSettings(&genericclioptions.ConfigFlags{ClusterName: &cl, Context: &ct})
	api, err := ks.GetContext("ct-1-2")
	require.NoError(t, err)
	stored := data.NewConfig(api)
	stored.Context.Metrics = &data.MetricsBinding{Source: "thanos", Matchers: `cluster="own"`}
	path := filepath.Join(config.AppContextsDir, data.SanitizeContextSubpath(cl, "ct-1-2"), data.MainConfigFile)
	require.NoError(t, data.NewDir(config.AppContextsDir).Save(path, stored))

	s := cfg.K9s.MetricsSpecFor("ct-1-2", "f")
	require.NotNil(t, s)
	assert.Equal(t, "thanos", s.Name)
	assert.Equal(t, `cluster="own"`, s.Matchers)

	// Then k9s.metrics.contexts, ahead of the fleet's binding.
	cfg = metricsConfig(t, metricsYAML)
	s = cfg.K9s.MetricsSpecFor("ct-1-2", "")
	require.NotNil(t, s)
	assert.Equal(t, "direct", s.Name)
	s = cfg.K9s.MetricsSpecFor("ct-1-2", "f")
	assert.Equal(t, "direct", s.Name)

	// The fleet's binding, only for that fleet.
	s = cfg.K9s.MetricsSpecFor("ct-1-1", "f")
	require.NotNil(t, s)
	assert.Equal(t, "thanos", s.Name)
	assert.Nil(t, cfg.K9s.MetricsSpecFor("ct-1-1", ""))
	assert.Nil(t, cfg.K9s.MetricsSpecFor("ct-1-1", "other"))

	// Then the default, then discovery.
	cfg.K9s.Metrics.Default = "direct"
	assert.Equal(t, "direct", cfg.K9s.MetricsSpecFor("ct-1-1", "").Name)
	cfg.K9s.Metrics.Default = ""
	cfg.K9s.Metrics.Discover = true
	s = cfg.K9s.MetricsSpecFor("ct-1-1", "")
	require.NotNil(t, s)
	assert.True(t, s.Discover)
	assert.Equal(t, "discover", s.Name)
	assert.True(t, s.Fallback)
	require.NoError(t, s.Err)
}

func TestMetricsSpecForMetricsServerIsExplicit(t *testing.T) {
	cfg := metricsConfig(t, metricsYAML)
	cfg.K9s.Metrics.Default = "thanos"

	assert.Nil(t, cfg.K9s.MetricsSpecFor("ct-1-3", "f"), "bound to metrics-server")
	assert.NotNil(t, cfg.K9s.MetricsSpecFor("ct-1-1", ""))
}

func TestMetricsSpecForBuildsTheSpec(t *testing.T) {
	cfg := metricsConfig(t, metricsYAML)

	s := cfg.K9s.MetricsSpecFor("ct-1-1", "f")
	require.NotNil(t, s)
	require.NoError(t, s.Err)
	assert.Equal(t, client.PrometheusKind, s.Kind)
	assert.Equal(t, &client.ServiceRef{Namespace: "monitoring", Name: "thanos-query", Port: "9090"}, s.Service)
	assert.Equal(t, `cluster="ct-1-1"`, s.Matchers, "${context} is expanded")
	assert.Equal(t, 4*time.Minute, s.RateWindow)
	assert.True(t, s.Fallback, "metrics-server is the default fallback")
	assert.Equal(t, prom.DefaultQueries(prom.CAdvisor), s.Queries)
	assert.Equal(t, prom.DefaultLabels(), s.Labels)
	assert.Equal(t, prom.DefaultGPUMetrics(), s.GPU.Metrics)

	s = cfg.K9s.MetricsSpecFor("ct-1-2", "")
	require.NotNil(t, s)
	require.NoError(t, s.Err)
	assert.Equal(t, "https://prom.example.com", s.URL)
	assert.False(t, s.Fallback)
	assert.Equal(t, 2*time.Second, s.Timeout)
	assert.Equal(t, prom.DefaultQueries(prom.Resource), s.Queries, "the profile picks the queries")
	assert.Equal(t, `cluster="x-cl-1"`, s.Matchers, "the binding's matchers replace the source's, ${cluster} is expanded")
}

func TestMetricsSpecForOverridesQueriesLabelsAndGPU(t *testing.T) {
	cfg := metricsConfig(t, `
k9s:
  metrics:
    default: p
    gpu:
      metrics: {util: global_util, memUnit: bytes}
      idle: {threshold: 10, window: 5m}
    sources:
      p:
        url: https://p
        queries: {podCPU: 'my_cpu{${matchers}}'}
        labels: {node: kubernetes_node}
        gpu:
          metrics: {temp: my_temp}
          labels: {node: [host]}
          temp: {critical: 95}
`)

	s := cfg.K9s.MetricsSpecFor("ct-1-1", "")
	require.NotNil(t, s)
	require.NoError(t, s.Err)
	assert.Equal(t, "my_cpu{${matchers}}", s.Queries.PodCPU)
	assert.Equal(t, prom.DefaultQueries(prom.CAdvisor).PodMEM, s.Queries.PodMEM)
	assert.Equal(t, "kubernetes_node", s.Labels.Node)
	assert.Equal(t, "global_util", s.GPU.Metrics.Util, "the common GPU settings apply")
	assert.Equal(t, "my_temp", s.GPU.Metrics.Temp, "the source's own on top")
	assert.Equal(t, prom.DefaultGPUMetrics().Power, s.GPU.Metrics.Power, "the rest stays")
	assert.EqualValues(t, 1, s.GPU.Metrics.MemUnit)
	assert.Equal(t, []string{"host"}, s.GPU.Labels.Node)
	assert.InDelta(t, 10.0, s.GPU.IdleThreshold, 0.001)
	assert.Equal(t, 5*time.Minute, s.GPU.IdleWindow)
	assert.InDelta(t, 95.0, s.GPU.TempCritical, 0.001)
}

func TestMetricsSpecForMisconfigurationFailsVisibly(t *testing.T) {
	uu := map[string]struct {
		binding string
		sources string
		err     string
	}{
		"unknown source": {binding: "nope", err: `unknown metrics source "nope", available sources: p`},
		"bad duration":   {binding: "p", sources: "timeout: soon", err: `invalid timeout "soon"`},
		"zero duration":  {binding: "p", sources: "rateWindow: 0s", err: `invalid rateWindow`},
		"bad fallback":   {binding: "p", sources: "fallback: x", err: `invalid fallback "x"`},
		"bad profile":    {binding: "p", sources: "profile: x", err: `invalid profile "x"`},
		"bad type":       {binding: "p", sources: "type: influx", err: `unsupported metrics source type "influx"`},
		"tls on service": {binding: "p", sources: "service: {namespace: m, name: p, port: 80}\n        caFile: /x", err: "only apply to a url"},
		"bad gpu window": {binding: "p", sources: "gpu: {idle: {window: x}}", err: `invalid gpu idle window "x"`},
	}
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			y := "k9s:\n  metrics:\n    default: " + u.binding + "\n    sources:\n      p:\n        url: https://p\n"
			if u.sources != "" {
				y += "        " + u.sources + "\n"
			}
			cfg := metricsConfig(t, y)

			s := cfg.K9s.MetricsSpecFor("ct-1-1", "")
			require.NotNil(t, s, "never silently metrics-server")
			require.Error(t, s.Err)
			assert.Contains(t, s.Err.Error(), u.err)
			assert.NotEmpty(t, s.Name)
		})
	}
}

func TestMetricsPortAcceptsAnInteger(t *testing.T) {
	var m config.Metrics
	require.NoError(t, yaml.Unmarshal([]byte("sources:\n  p: {service: {namespace: m, name: p, port: 9090}}\n"), &m))
	assert.Equal(t, "9090", m.Sources["p"].Service.Port)
	require.NoError(t, yaml.Unmarshal([]byte("sources:\n  p: {service: {namespace: m, name: p, port: web}}\n"), &m))
	assert.Equal(t, "web", m.Sources["p"].Service.Port)
}

func TestMergeCopiesMetrics(t *testing.T) {
	cfg := mock.NewMockConfig(t)
	other := metricsConfig(t, metricsYAML)

	cfg.K9s.Merge(other.K9s)
	assert.Equal(t, other.K9s.Metrics, cfg.K9s.Metrics)

	cfg.K9s.Merge(mock.NewMockConfig(t).K9s)
	assert.NotNil(t, cfg.K9s.Metrics, "a config without metrics does not erase them")
}

func TestSaveFleetKeepsItsMetricsBinding(t *testing.T) {
	useConfigFile(t)
	cfg := metricsConfig(t, metricsYAML)

	require.NoError(t, cfg.SaveFleet("f", config.FleetSelection{Contexts: []string{"ct-1-1", "ct-1-3"}, Primary: "ct-1-1"}))
	f, ok := cfg.FleetDef("f")
	require.True(t, ok)
	assert.Equal(t, []string{"ct-1-1", "ct-1-3"}, f.Contexts)
	require.NotNil(t, f.Metrics)
	assert.Equal(t, "thanos", f.Metrics.Source)
}

func TestTrafficSettingsDefaults(t *testing.T) {
	cfg := mock.NewMockConfig(t)

	s := cfg.K9s.TrafficSettings()
	require.NoError(t, s.Err)
	var zero client.TrafficSpec
	assert.Equal(t, zero.Normalized(), s)
	assert.Equal(t, 5*time.Second, s.Interval)
	assert.Equal(t, prom.DefaultTrafficMetrics(), s.Metrics)

	cfg = metricsConfig(t, "k9s:\n  metrics: {default: metrics-server}\n")
	assert.Equal(t, s, cfg.K9s.TrafficSettings(), "metrics without traffic settings")
}

func TestTrafficSettingsOverride(t *testing.T) {
	cfg := metricsConfig(t, `
k9s:
  metrics:
    traffic:
      interval: 1s
      window: 30s
      timeout: 2s
      lookback: 6h
      history: 60
      metrics: {requests: mesh_requests_total}
      labels: {pod: [kubernetes_pod_name]}
`)

	s := cfg.K9s.TrafficSettings()
	require.NoError(t, s.Err)
	assert.Equal(t, time.Second, s.Interval)
	assert.Equal(t, 30*time.Second, s.Window)
	assert.Equal(t, 2*time.Second, s.Timeout)
	assert.Equal(t, 6*time.Hour, s.Lookback)
	assert.Equal(t, 60, s.History)
	assert.Equal(t, "mesh_requests_total", s.Metrics.Requests)
	assert.Equal(t, prom.DefaultTrafficMetrics().Duration, s.Metrics.Duration, "the rest stays")
	assert.Equal(t, []string{"kubernetes_pod_name"}, s.Metrics.PodLabels)
}

func TestTrafficSettingsMisconfigurationFailsVisibly(t *testing.T) {
	uu := map[string]struct{ traffic, err string }{
		"bad duration":   {"interval: soon", `invalid traffic interval "soon"`},
		"zero duration":  {"window: 0s", `invalid traffic window "0s"`},
		"bad lookback":   {"lookback: -1h", `invalid traffic lookback "-1h"`},
		"bad history":    {"history: -3", "invalid traffic history -3"},
		"bad metric":     {"metrics: {requests: 'a{b}'}", `invalid traffic metric name "a{b}"`},
		"bad duration m": {"metrics: {duration: 'a b'}", `invalid traffic metric name "a b"`},
		"bad label":      {"labels: {pod: [pod, 'x\"y']}", "invalid traffic pod label"},
	}
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			cfg := metricsConfig(t, "k9s:\n  metrics:\n    traffic: {"+u.traffic+"}\n")

			s := cfg.K9s.TrafficSettings()
			require.Error(t, s.Err)
			assert.Contains(t, s.Err.Error(), u.err)
			assert.Equal(t, 5*time.Second, s.Interval, "defaults stay applied")
		})
	}
}
