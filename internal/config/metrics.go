// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config

import (
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/slogs"
)

var (
	metricName = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)
	labelName  = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
)

const (
	// MetricsServerSource is the reserved name of the in cluster metrics-server.
	MetricsServerSource = "metrics-server"
	// MetricsDiscoverSource is the reserved name of the Prometheus discovery.
	MetricsDiscoverSource = "discover"

	fallbackNone = "none"
	memUnitMiB   = "MiB"
	memUnitBytes = "bytes"
)

// Metrics tells where the usage of nodes, pods and containers comes from.
type Metrics struct {
	// Default is the source of the contexts nothing else binds. Blank means
	// metrics-server.
	Default string `json:"default,omitempty" yaml:"default,omitempty"`
	// Discover looks for a Prometheus Service on the contexts that are not bound.
	Discover bool `json:"discover,omitempty" yaml:"discover,omitempty"`
	// Sources are the named sources.
	Sources map[string]*MetricsSource `json:"sources,omitempty" yaml:"sources,omitempty"`
	// Contexts binds contexts to sources.
	Contexts map[string]*data.MetricsBinding `json:"contexts,omitempty" yaml:"contexts,omitempty"`
	// GPU says how to read GPU series, for every source.
	GPU *GPUMetrics `json:"gpu,omitempty" yaml:"gpu,omitempty"`
	// Traffic says how the traffic of a service is sampled, for every source.
	Traffic *TrafficMetrics `json:"traffic,omitempty" yaml:"traffic,omitempty"`
}

// MetricsSource is a named metrics source.
type MetricsSource struct {
	Type               string       `json:"type,omitempty" yaml:"type,omitempty"`
	URL                string       `json:"url,omitempty" yaml:"url,omitempty"`
	Service            *PromService `json:"service,omitempty" yaml:"service,omitempty"`
	PathPrefix         string       `json:"pathPrefix,omitempty" yaml:"pathPrefix,omitempty"`
	Profile            string       `json:"profile,omitempty" yaml:"profile,omitempty"`
	Matchers           string       `json:"matchers,omitempty" yaml:"matchers,omitempty"`
	Timeout            string       `json:"timeout,omitempty" yaml:"timeout,omitempty"`
	Wait               string       `json:"wait,omitempty" yaml:"wait,omitempty"`
	TTL                string       `json:"ttl,omitempty" yaml:"ttl,omitempty"`
	StaleAfter         string       `json:"staleAfter,omitempty" yaml:"staleAfter,omitempty"`
	RateWindow         string       `json:"rateWindow,omitempty" yaml:"rateWindow,omitempty"`
	Fallback           string       `json:"fallback,omitempty" yaml:"fallback,omitempty"`
	InsecureSkipVerify bool         `json:"insecureSkipVerify,omitempty" yaml:"insecureSkipVerify,omitempty"`
	CAFile             string       `json:"caFile,omitempty" yaml:"caFile,omitempty"`
	Queries            *PromQueries `json:"queries,omitempty" yaml:"queries,omitempty"`
	Labels             *PromLabels  `json:"labels,omitempty" yaml:"labels,omitempty"`
	GPU                *GPUMetrics  `json:"gpu,omitempty" yaml:"gpu,omitempty"`
}

// PromService is a Service reached through the API server proxy.
type PromService struct {
	Namespace string `json:"namespace" yaml:"namespace"`
	Name      string `json:"name" yaml:"name"`
	// Port is a port number or name.
	Port   string `json:"port" yaml:"port"`
	Scheme string `json:"scheme,omitempty" yaml:"scheme,omitempty"`
}

// PromQueries override the query templates of a profile.
type PromQueries struct {
	PodCPU  string `json:"podCPU,omitempty" yaml:"podCPU,omitempty"`
	PodMEM  string `json:"podMEM,omitempty" yaml:"podMEM,omitempty"`
	NodeCPU string `json:"nodeCPU,omitempty" yaml:"nodeCPU,omitempty"`
	NodeMEM string `json:"nodeMEM,omitempty" yaml:"nodeMEM,omitempty"`
}

// PromLabels rename the labels the queries return.
type PromLabels struct {
	Namespace string `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	Pod       string `json:"pod,omitempty" yaml:"pod,omitempty"`
	Container string `json:"container,omitempty" yaml:"container,omitempty"`
	Node      string `json:"node,omitempty" yaml:"node,omitempty"`
}

// GPUMetrics says how to read the series of a GPU exporter. What is not
// set keeps the DCGM exporter's value.
type GPUMetrics struct {
	Metrics *GPUMetricNames `json:"metrics,omitempty" yaml:"metrics,omitempty"`
	Labels  *GPULabelNames  `json:"labels,omitempty" yaml:"labels,omitempty"`
	Idle    *GPUIdle        `json:"idle,omitempty" yaml:"idle,omitempty"`
	Temp    *GPUTemp        `json:"temp,omitempty" yaml:"temp,omitempty"`
}

// GPUMetricNames are the names of the series of an exporter.
type GPUMetricNames struct {
	Util     string `json:"util,omitempty" yaml:"util,omitempty"`
	MemUsed  string `json:"memUsed,omitempty" yaml:"memUsed,omitempty"`
	MemFree  string `json:"memFree,omitempty" yaml:"memFree,omitempty"`
	MemTotal string `json:"memTotal,omitempty" yaml:"memTotal,omitempty"`
	Temp     string `json:"temp,omitempty" yaml:"temp,omitempty"`
	Power    string `json:"power,omitempty" yaml:"power,omitempty"`
	// MemUnit is the unit of the memory series: MiB or bytes.
	MemUnit string `json:"memUnit,omitempty" yaml:"memUnit,omitempty"`
}

// GPULabelNames list the labels to read each piece of information from. The
// first one a sample has wins.
type GPULabelNames struct {
	GPU       []string `json:"gpu,omitempty" yaml:"gpu,omitempty"`
	UUID      []string `json:"uuid,omitempty" yaml:"uuid,omitempty"`
	Model     []string `json:"model,omitempty" yaml:"model,omitempty"`
	Node      []string `json:"node,omitempty" yaml:"node,omitempty"`
	Namespace []string `json:"namespace,omitempty" yaml:"namespace,omitempty"`
	Pod       []string `json:"pod,omitempty" yaml:"pod,omitempty"`
	Container []string `json:"container,omitempty" yaml:"container,omitempty"`
	Instance  []string `json:"instance,omitempty" yaml:"instance,omitempty"`
}

// GPUIdle defines when an allocated GPU counts as idle.
type GPUIdle struct {
	// Threshold is a utilization in percent.
	Threshold float64 `json:"threshold,omitempty" yaml:"threshold,omitempty"`
	// Window is how long the utilization must stay under the threshold.
	Window string `json:"window,omitempty" yaml:"window,omitempty"`
}

// GPUTemp holds the temperatures, in °C, that get colored.
type GPUTemp struct {
	Warn     float64 `json:"warn,omitempty" yaml:"warn,omitempty"`
	Critical float64 `json:"critical,omitempty" yaml:"critical,omitempty"`
}

// TrafficMetrics says how often and from which series the traffic of a service
// is sampled. What is not set keeps the Istio value.
type TrafficMetrics struct {
	Interval string `json:"interval,omitempty" yaml:"interval,omitempty"`
	Window   string `json:"window,omitempty" yaml:"window,omitempty"`
	Timeout  string `json:"timeout,omitempty" yaml:"timeout,omitempty"`
	Lookback string `json:"lookback,omitempty" yaml:"lookback,omitempty"`
	// History is the number of samples kept.
	History int                 `json:"history,omitempty" yaml:"history,omitempty"`
	Metrics *TrafficMetricNames `json:"metrics,omitempty" yaml:"metrics,omitempty"`
	Labels  *TrafficLabelNames  `json:"labels,omitempty" yaml:"labels,omitempty"`
}

// TrafficMetricNames are the names of the series of a mesh.
type TrafficMetricNames struct {
	Requests string `json:"requests,omitempty" yaml:"requests,omitempty"`
	Duration string `json:"duration,omitempty" yaml:"duration,omitempty"`
}

// TrafficLabelNames list the labels to read each piece of information from. The
// first one a sample has wins.
type TrafficLabelNames struct {
	Pod []string `json:"pod,omitempty" yaml:"pod,omitempty"`
}

// TrafficSettings returns how the traffic of a service is sampled, defaults
// applied. A problem with the configuration is reported by the spec itself.
func (k *K9s) TrafficSettings() client.TrafficSpec {
	k.mx.RLock()
	defer k.mx.RUnlock()

	var t *TrafficMetrics
	if k.Metrics != nil {
		t = k.Metrics.Traffic
	}
	s, err := fillTraffic(t)
	s.Err = err

	return s.Normalized()
}

func fillTraffic(t *TrafficMetrics) (client.TrafficSpec, error) {
	var s client.TrafficSpec
	if t == nil {
		return s, nil
	}
	for _, d := range []struct {
		name, val string
		to        *time.Duration
	}{
		{"interval", t.Interval, &s.Interval},
		{"window", t.Window, &s.Window},
		{"timeout", t.Timeout, &s.Timeout},
		{"lookback", t.Lookback, &s.Lookback},
	} {
		if d.val == "" {
			continue
		}
		v, err := time.ParseDuration(d.val)
		if err != nil || v <= 0 {
			return s, fmt.Errorf("invalid traffic %s %q: want a positive duration such as 5s", d.name, d.val)
		}
		*d.to = v
	}
	if t.History < 0 {
		return s, fmt.Errorf("invalid traffic history %d: want a positive number of samples", t.History)
	}
	s.History = t.History

	// Names are part of the queries: they can't carry anything but a name.
	if n := t.Metrics; n != nil {
		for _, v := range []string{n.Requests, n.Duration} {
			if v != "" && !metricName.MatchString(v) {
				return s, fmt.Errorf("invalid traffic metric name %q", v)
			}
		}
		s.Metrics.Requests, s.Metrics.Duration = n.Requests, n.Duration
	}
	if l := t.Labels; l != nil {
		for _, v := range l.Pod {
			if !labelName.MatchString(v) {
				return s, fmt.Errorf("invalid traffic pod label %q", v)
			}
		}
		setList(&s.Metrics.PodLabels, l.Pod)
	}

	return s, nil
}

// MetricsSpecFor returns how the metrics of a context are served, or nil for
// metrics-server. The first of these that applies wins: the binding in the
// context's own configuration, k9s.metrics.contexts, the binding of the named
// fleet, k9s.metrics.default, discovery. A problem with the configuration is
// reported by the spec itself, so that the metrics of the context fail visibly
// instead of silently coming from somewhere else.
func (k *K9s) MetricsSpecFor(contextName, fleetName string) *client.MetricsSpec {
	var (
		bind  *data.MetricsBinding
		cname string
	)
	if ct, err := k.ContextFor(contextName); err != nil {
		slog.Warn("Unable to read the context configuration for its metrics source",
			slogs.Context, contextName, slogs.Error, err)
	} else if ct != nil {
		bind, cname = ct.Metrics, ct.GetClusterName()
	}

	k.mx.RLock()
	defer k.mx.RUnlock()

	mc := k.Metrics
	if mc == nil {
		mc = new(Metrics)
	}
	if bind == nil {
		bind = mc.Contexts[contextName]
	}
	if bind == nil && fleetName != "" && k.Fleets[fleetName] != nil {
		bind = k.Fleets[fleetName].Metrics
	}
	if bind == nil && mc.Default != "" {
		bind = &data.MetricsBinding{Source: mc.Default}
	}
	if bind == nil && mc.Discover {
		bind = &data.MetricsBinding{Source: MetricsDiscoverSource}
	}
	if bind == nil || bind.Source == "" {
		return nil
	}

	return mc.specFor(bind, contextName, cname)
}

func (m *Metrics) specFor(b *data.MetricsBinding, contextName, clusterName string) *client.MetricsSpec {
	var src *MetricsSource
	switch b.Source {
	case MetricsServerSource:
		return nil
	case MetricsDiscoverSource:
		src = &MetricsSource{Type: string(client.PrometheusKind)}
	default:
		src = m.Sources[b.Source]
	}
	if src == nil {
		return &client.MetricsSpec{
			Name: b.Source,
			Kind: client.PrometheusKind,
			Err: fmt.Errorf("unknown metrics source %q, available sources: %s",
				b.Source, strings.Join(slices.Sorted(maps.Keys(m.Sources)), ", ")),
		}
	}
	if src.Type == MetricsServerSource {
		return nil
	}

	s := &client.MetricsSpec{
		Name:        b.Source,
		Kind:        client.PrometheusKind,
		Discover:    b.Source == MetricsDiscoverSource,
		URL:         src.URL,
		PathPrefix:  src.PathPrefix,
		TLSInsecure: src.InsecureSkipVerify,
		CAFile:      src.CAFile,
		Fallback:    true,
	}
	if src.Type != "" && src.Type != string(client.PrometheusKind) {
		s.Err = fmt.Errorf("unsupported metrics source type %q", src.Type)
		return s
	}
	if sv := src.Service; sv != nil {
		s.Service = &client.ServiceRef{Namespace: sv.Namespace, Name: sv.Name, Port: sv.Port, Scheme: sv.Scheme}
	}
	if s.Service != nil && (src.InsecureSkipVerify || src.CAFile != "") {
		s.Err = fmt.Errorf("insecureSkipVerify and caFile only apply to a url, not to a service")
		return s
	}

	matchers := src.Matchers
	if b.Matchers != "" {
		matchers = b.Matchers
	}
	s.Matchers = expandMatchers(matchers, contextName, clusterName)

	s.Err = m.fill(s, src)

	return s
}

// fill sets what the source tunes: durations, queries, labels and GPU series.
func (m *Metrics) fill(s *client.MetricsSpec, src *MetricsSource) error {
	for _, d := range []struct {
		name, val string
		to        *time.Duration
	}{
		{"timeout", src.Timeout, &s.Timeout},
		{"wait", src.Wait, &s.Wait},
		{"ttl", src.TTL, &s.TTL},
		{"staleAfter", src.StaleAfter, &s.StaleAfter},
		{"rateWindow", src.RateWindow, &s.RateWindow},
	} {
		if d.val == "" {
			continue
		}
		v, err := time.ParseDuration(d.val)
		if err != nil || v <= 0 {
			return fmt.Errorf("invalid %s %q: want a positive duration such as 3s", d.name, d.val)
		}
		*d.to = v
	}

	switch src.Fallback {
	case "", MetricsServerSource:
	case fallbackNone:
		s.Fallback = false
	default:
		return fmt.Errorf("invalid fallback %q: want metrics-server or none", src.Fallback)
	}

	switch p := prom.Profile(src.Profile); p {
	case "", prom.CAdvisor, prom.Resource:
		s.Queries = prom.DefaultQueries(p)
	default:
		return fmt.Errorf("invalid profile %q: want %s or %s", src.Profile, prom.CAdvisor, prom.Resource)
	}
	if q := src.Queries; q != nil {
		set(&s.Queries.PodCPU, q.PodCPU)
		set(&s.Queries.PodMEM, q.PodMEM)
		set(&s.Queries.NodeCPU, q.NodeCPU)
		set(&s.Queries.NodeMEM, q.NodeMEM)
	}
	s.Labels = prom.DefaultLabels()
	if l := src.Labels; l != nil {
		set(&s.Labels.Namespace, l.Namespace)
		set(&s.Labels.Pod, l.Pod)
		set(&s.Labels.Container, l.Container)
		set(&s.Labels.Node, l.Node)
	}

	return fillGPU(&s.GPU, m.GPU, src.GPU)
}

// fillGPU applies the GPU settings that are common to all sources, then the
// source's own, over the defaults.
func fillGPU(g *client.GPUSpec, gg ...*GPUMetrics) error {
	g.Metrics, g.Labels = prom.DefaultGPUMetrics(), prom.DefaultGPULabels()
	for _, c := range gg {
		if c == nil {
			continue
		}
		if n := c.Metrics; n != nil {
			set(&g.Metrics.Util, n.Util)
			set(&g.Metrics.MemUsed, n.MemUsed)
			set(&g.Metrics.MemFree, n.MemFree)
			set(&g.Metrics.MemTotal, n.MemTotal)
			set(&g.Metrics.Temp, n.Temp)
			set(&g.Metrics.Power, n.Power)
			switch n.MemUnit {
			case "":
			case memUnitMiB:
				g.Metrics.MemUnit = 1 << 20
			case memUnitBytes:
				g.Metrics.MemUnit = 1
			default:
				return fmt.Errorf("invalid gpu memUnit %q: want %s or %s", n.MemUnit, memUnitMiB, memUnitBytes)
			}
		}
		if l := c.Labels; l != nil {
			setList(&g.Labels.GPU, l.GPU)
			setList(&g.Labels.UUID, l.UUID)
			setList(&g.Labels.Model, l.Model)
			setList(&g.Labels.Node, l.Node)
			setList(&g.Labels.Namespace, l.Namespace)
			setList(&g.Labels.Pod, l.Pod)
			setList(&g.Labels.Container, l.Container)
			setList(&g.Labels.Instance, l.Instance)
		}
		if i := c.Idle; i != nil {
			if i.Threshold > 0 {
				g.IdleThreshold = i.Threshold
			}
			if i.Window != "" {
				w, err := time.ParseDuration(i.Window)
				if err != nil || w <= 0 {
					return fmt.Errorf("invalid gpu idle window %q: want a positive duration such as 10m", i.Window)
				}
				g.IdleWindow = w
			}
		}
		if t := c.Temp; t != nil {
			if t.Warn > 0 {
				g.TempWarn = t.Warn
			}
			if t.Critical > 0 {
				g.TempCritical = t.Critical
			}
		}
	}

	return nil
}

func set(dst *string, v string) {
	if v != "" {
		*dst = v
	}
}

func setList(dst *[]string, v []string) {
	if len(v) > 0 {
		*dst = slices.Clone(v)
	}
}

// expandMatchers replaces ${context} and ${cluster} with the values of the
// context, escaped to sit inside a quoted label value.
func expandMatchers(m, contextName, clusterName string) string {
	if !strings.Contains(m, "${") {
		return m
	}
	esc := strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace
	if clusterName == "" {
		clusterName = contextName
	}

	return strings.NewReplacer("${context}", esc(contextName), "${cluster}", esc(clusterName)).Replace(m)
}
