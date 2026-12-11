// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	mv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"
)

// MetricsKind identifies a kind of metrics source.
type MetricsKind string

const (
	// MetricsServerKind is the in cluster metrics-server. This is the default.
	MetricsServerKind MetricsKind = "metrics-server"
	// PrometheusKind is a Prometheus compatible query API.
	PrometheusKind MetricsKind = "prometheus"
)

const (
	defaultMetricsTimeout    = 3 * time.Second
	defaultMetricsWait       = time.Second
	defaultMetricsTTL        = 15 * time.Second
	defaultMetricsRateWindow = 2 * time.Minute
	defaultGPUIdleThreshold  = 5
	defaultGPUIdleWindow     = 10 * time.Minute
	defaultGPUTempWarn       = 80
	defaultGPUTempCritical   = 90

	defaultTrafficInterval = 5 * time.Second
	defaultTrafficWindow   = time.Minute
	defaultTrafficTimeout  = 4 * time.Second
	defaultTrafficLookback = time.Hour
	defaultTrafficHistory  = 120
)

const schemeHTTP = "http"

// ServiceRef designates a Service of the cluster, reached through the API server proxy.
type ServiceRef struct{ Namespace, Name, Port, Scheme string }

// String renders the reference as namespace/[scheme:]name[:port].
func (s ServiceRef) String() string {
	n := s.Name
	if s.Scheme != "" {
		n = s.Scheme + ":" + n
	}
	if s.Port != "" {
		n += ":" + s.Port
	}

	return s.Namespace + "/" + n
}

// MetricsSpec is how a connection's metrics are served. nil means metrics-server.
type MetricsSpec struct {
	// Name is the configured source name; "discover" when discovered.
	Name string
	Kind MetricsKind
	// Discover finds a Prometheus Service (URL and Service unset).
	Discover    bool
	URL         string
	Service     *ServiceRef
	PathPrefix  string
	TLSInsecure bool
	CAFile      string
	// Timeout bounds a query, default 3s.
	Timeout time.Duration
	// Wait is the longest a table refresh waits for a query, default 1s.
	Wait time.Duration
	// TTL is how long an answer is fresh, default 15s.
	TTL time.Duration
	// StaleAfter is how long the last good answer is still served when the
	// source fails or is slow, default 2*TTL.
	StaleAfter time.Duration
	// RateWindow is the window of rate(), default 2m.
	RateWindow time.Duration
	// Fallback uses metrics-server when this source fails.
	Fallback bool
	// Matchers are extra label matchers, expanded for the context: cluster="prod-eu".
	Matchers string
	Queries  prom.Queries
	Labels   prom.Labels
	GPU      GPUSpec
	// Err is a misconfiguration: the source fails visibly with it.
	Err error
}

// GPUSpec tells where to find GPU metrics and how to read them.
type GPUSpec struct {
	Metrics prom.GPUMetrics
	Labels  prom.GPULabels
	// IdleThreshold is a utilization in percent, default 5.
	IdleThreshold float64
	// IdleWindow is how long a device must stay under the threshold, default 10m.
	IdleWindow time.Duration
	// TempWarn and TempCritical are temperatures in °C, default 80 and 90.
	TempWarn, TempCritical float64
}

// TrafficSpec tells how often and from which series the traffic of a service is
// sampled. It is the same for every source.
type TrafficSpec struct {
	// Interval is the time between two samples, default 5s.
	Interval time.Duration
	// Window is the window of rate(), default 1m.
	Window time.Duration
	// Timeout bounds a sample, default 4s.
	Timeout time.Duration
	// Lookback is how far back a service must have reported to count as meshed, default 1h.
	Lookback time.Duration
	// History is the number of samples kept, default 120.
	History int
	Metrics prom.TrafficMetrics
	// Err is a misconfiguration: sampling fails visibly with it.
	Err error
}

// Normalized returns a copy of s with every unset knob defaulted.
func (s *TrafficSpec) Normalized() TrafficSpec {
	n := *s
	n.Interval = orDur(n.Interval, defaultTrafficInterval)
	n.Window = orDur(n.Window, defaultTrafficWindow)
	n.Timeout = orDur(n.Timeout, defaultTrafficTimeout)
	n.Lookback = orDur(n.Lookback, defaultTrafficLookback)
	if n.History <= 0 {
		n.History = defaultTrafficHistory
	}
	d := prom.DefaultTrafficMetrics()
	n.Metrics.Requests = orStr(n.Metrics.Requests, d.Requests)
	n.Metrics.Duration = orStr(n.Metrics.Duration, d.Duration)
	n.Metrics.PodLabels = orList(n.Metrics.PodLabels, d.PodLabels)

	return n
}

// StaleWindow is how long the source serves its last good answer when it
// fails or is slow, defaults applied.
func (s *MetricsSpec) StaleWindow() time.Duration {
	return s.normalized().StaleAfter
}

// normalized returns a copy of s with every unset knob defaulted. Fallback is
// left alone: it is on by default, which only the config layer can tell.
func (s *MetricsSpec) normalized() *MetricsSpec {
	n := *s
	n.Timeout = orDur(n.Timeout, defaultMetricsTimeout)
	n.Wait = orDur(n.Wait, defaultMetricsWait)
	n.TTL = orDur(n.TTL, defaultMetricsTTL)
	n.StaleAfter = max(orDur(n.StaleAfter, 2*n.TTL), n.TTL)
	n.RateWindow = orDur(n.RateWindow, defaultMetricsRateWindow)

	q, dq := &n.Queries, prom.DefaultQueries(prom.CAdvisor)
	q.PodCPU, q.PodMEM = orStr(q.PodCPU, dq.PodCPU), orStr(q.PodMEM, dq.PodMEM)
	q.NodeCPU, q.NodeMEM = orStr(q.NodeCPU, dq.NodeCPU), orStr(q.NodeMEM, dq.NodeMEM)
	q.NodeAllocCPU, q.NodeAllocMEM = orStr(q.NodeAllocCPU, dq.NodeAllocCPU), orStr(q.NodeAllocMEM, dq.NodeAllocMEM)

	l, dl := &n.Labels, prom.DefaultLabels()
	l.Namespace, l.Pod = orStr(l.Namespace, dl.Namespace), orStr(l.Pod, dl.Pod)
	l.Container, l.Node = orStr(l.Container, dl.Container), orStr(l.Node, dl.Node)

	g := &n.GPU
	if g.Metrics == (prom.GPUMetrics{}) {
		g.Metrics = prom.DefaultGPUMetrics()
	}
	if g.Metrics.MemUnit <= 0 {
		g.Metrics.MemUnit = 1
	}
	dgl := prom.DefaultGPULabels()
	gl := &g.Labels
	gl.GPU, gl.UUID, gl.Model = orList(gl.GPU, dgl.GPU), orList(gl.UUID, dgl.UUID), orList(gl.Model, dgl.Model)
	gl.Node, gl.Namespace = orList(gl.Node, dgl.Node), orList(gl.Namespace, dgl.Namespace)
	gl.Pod, gl.Container, gl.Instance = orList(gl.Pod, dgl.Pod), orList(gl.Container, dgl.Container), orList(gl.Instance, dgl.Instance)
	if g.IdleThreshold <= 0 {
		g.IdleThreshold = defaultGPUIdleThreshold
	}
	g.IdleWindow = orDur(g.IdleWindow, defaultGPUIdleWindow)
	if g.TempWarn <= 0 {
		g.TempWarn = defaultGPUTempWarn
	}
	if g.TempCritical <= 0 {
		g.TempCritical = defaultGPUTempCritical
	}

	return &n
}

func orDur(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}

	return def
}

func orStr(s, def string) string {
	if s != "" {
		return s
	}

	return def
}

func orList(l, def []string) []string {
	if len(l) > 0 {
		return l
	}

	return def
}

// MetricsState tells how well a metrics source currently serves.
type MetricsState int

const (
	// MetricsOK means the source serves fresh answers.
	MetricsOK MetricsState = iota
	// MetricsStale means the last good answer is served: the source is failing or slow.
	MetricsStale
	// MetricsFallback means the source failed and metrics-server is served instead.
	MetricsFallback
	// MetricsFailed means there is nothing to serve.
	MetricsFailed
)

// MetricsStatus reports what a connection's metrics source is doing.
type MetricsStatus struct {
	// Source is a description such as "prometheus monitoring/http:prometheus-operated:9090".
	Source string
	Kind   MetricsKind
	State  MetricsState
	Err    error
	// Since is the time of the last state change.
	Since time.Time
	// Default is set for the default metrics-server source: there is nothing to tell the user.
	Default bool
}

// Short renders the state in a few characters: "prom", "prom stale", "ms fallback", "prom ✗".
func (s MetricsStatus) Short() string { //nolint:gocritic // a status is a value to read.
	base := "ms"
	if s.Kind == PrometheusKind {
		base = "prom"
	}
	switch s.State {
	case MetricsStale:
		return base + " stale"
	case MetricsFallback:
		return "ms fallback"
	case MetricsFailed:
		return base + " ✗"
	default:
		return base
	}
}

// statusTracker holds the status of a source and when it changed.
type statusTracker struct {
	mx sync.Mutex
	st MetricsStatus
}

func newStatusTracker(source string, kind MetricsKind, isDefault bool) *statusTracker {
	return &statusTracker{st: MetricsStatus{Source: source, Kind: kind, Since: time.Now(), Default: isDefault}}
}

// set records a state, noting the time only when it changes.
func (t *statusTracker) set(state MetricsState, err error) {
	t.mx.Lock()
	defer t.mx.Unlock()

	if t.st.State != state {
		t.st.Since = time.Now()
	}
	t.st.State, t.st.Err = state, err
}

func (t *statusTracker) get() MetricsStatus {
	t.mx.Lock()
	defer t.mx.Unlock()

	return t.st
}

// MetricsBackend fetches raw usage. Implemented by metricsAPI and promBackend.
type MetricsBackend interface {
	Kind() MetricsKind
	Describe() string
	Available() bool
	CanReadNodes() bool
	FetchNodesMetrics(ctx context.Context) (*mv1beta1.NodeMetricsList, error)
	FetchPodsMetrics(ctx context.Context, ns string) (*mv1beta1.PodMetricsList, error)
}

// QueryBackend runs arbitrary instant PromQL (named series, GPU).
type QueryBackend interface {
	Query(ctx context.Context, q string) (prom.Vector, error)
}

// Answer is what a query got.
type Answer struct {
	Vec prom.Vector
	// At is when the answer was fetched.
	At time.Time
	// Stale is the reason the answer is not a fresh one: it is the last good
	// answer, served because the source is failing or slow.
	Stale error
}

// Batch says how queries that belong together are run.
type Batch struct {
	// MaxAge is how old an answer may be and still be served as fresh. The
	// source's TTL when it is not positive.
	MaxAge time.Duration
	// MixedClusters is set when the queries tell clusters apart themselves.
	// Otherwise a source that holds series of several clusters and has no
	// matchers to pick one is refused: aggregations over it would mix them.
	MixedClusters bool
}

// batchBackend is a QueryBackend that runs queries together and tells how
// fresh each answer is.
type batchBackend interface {
	batch(ctx context.Context, o Batch, qq ...string) ([]Answer, error)
}

var (
	// ErrNoQuerySource is returned when the metrics source can't run queries.
	ErrNoQuerySource = errors.New("metrics source does not run queries")
	// ErrNoGPUSource is returned when no source can tell about GPUs.
	ErrNoGPUSource = errors.New("no GPU metrics source configured")
	// errSlowAnswer marks an answer that took longer than the age asked for.
	errSlowAnswer = errors.New("the answer took longer than the age asked for")

	// ErrMetricsPending is returned when a source is still answering.
	ErrMetricsPending = errors.New("metrics not ready yet")
)

// initSource picks the backend the connection's config asks for.
func (m *MetricsServer) initSource(c Connection) {
	api := newMetricsAPI(c, m.cache)
	if c != nil {
		if cfg := c.Config(); cfg != nil {
			m.spec = cfg.MetricsSpec()
		}
	}
	if m.spec == nil {
		m.src = api
		m.status = newStatusTracker(api.Describe(), MetricsServerKind, true)
		return
	}

	m.status = newStatusTracker("", m.spec.Kind, false)
	m.src = newPromBackend(c, m.spec, api, m.status)
}

// HasMetrics checks if the connection's metrics source can serve.
func (m *MetricsServer) HasMetrics() bool {
	return m.src.Available()
}

// CanReadNodes checks if the source can serve node metrics.
func (m *MetricsServer) CanReadNodes() bool {
	return m.src.CanReadNodes()
}

// Status reports what the metrics source is doing.
func (m *MetricsServer) Status() MetricsStatus {
	st := m.status.get()
	st.Source = m.src.Describe()

	return st
}

// Spec returns the spec the source was built from. It is nil for metrics-server.
func (m *MetricsServer) Spec() *MetricsSpec {
	return m.spec
}

// Query runs an instant PromQL query on the metrics source.
func (m *MetricsServer) Query(ctx context.Context, q string) (prom.Vector, error) {
	qb, ok := m.src.(QueryBackend)
	if !ok {
		return nil, ErrNoQuerySource
	}

	return qb.Query(ctx, q)
}

// QueryBatch runs instant PromQL queries on the metrics source together: one
// answer per query, in order. The status is settled once for all of them, the
// way the pods and nodes metrics settle it, so that a fresh answer cannot hide
// a stale or failed one. It never falls back to metrics-server.
func (m *MetricsServer) QueryBatch(ctx context.Context, o Batch, qq ...string) ([]Answer, error) {
	bb, ok := m.src.(batchBackend)
	if !ok {
		return nil, ErrNoQuerySource
	}

	return bb.batch(ctx, o, qq...)
}

// QueryRange runs a PromQL range query on the metrics source, through the
// transport its spec selects (url, service or discovery). It does not touch the
// instant query cache or the source status.
func (m *MetricsServer) QueryRange(ctx context.Context, q string, start, end time.Time, step time.Duration) (prom.Matrix, []string, error) {
	rb, ok := m.src.(interface {
		queryRange(context.Context, string, time.Time, time.Time, time.Duration) (prom.Matrix, []string, error)
	})
	if !ok {
		return nil, nil, ErrNoQuerySource
	}

	return rb.queryRange(ctx, q, start, end, step)
}

// QueryAnswer runs one query that tells clusters apart itself. See QueryBatch.
func (m *MetricsServer) QueryAnswer(ctx context.Context, q string, maxAge time.Duration) (Answer, error) {
	aa, err := m.QueryBatch(ctx, Batch{MaxAge: maxAge, MixedClusters: true}, q)
	if err != nil {
		return Answer{}, err
	}

	return aa[0], nil
}

// GPUSpec returns how to read GPU metrics. It is false when the source runs no queries.
func (m *MetricsServer) GPUSpec() (GPUSpec, bool) {
	if _, ok := m.src.(QueryBackend); !ok {
		return GPUSpec{}, false
	}

	return m.spec.normalized().GPU, true
}
