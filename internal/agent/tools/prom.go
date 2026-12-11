// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/fleet"
)

const (
	defaultPromLimit   = 50
	defaultPromStep    = time.Minute
	defaultPromTimeout = 10 * time.Second
)

type promPoint struct {
	At    string  `json:"at"`
	Value float64 `json:"value"`
}

type promSeries struct {
	Labels map[string]string `json:"labels,omitempty"`
	Value  *float64          `json:"value,omitempty"`
	At     string            `json:"at,omitempty"`
	Points []promPoint       `json:"points,omitempty"`
}

type promClusterResult struct {
	Cluster   string       `json:"cluster"`
	Series    []promSeries `json:"series,omitempty"`
	Warnings  []string     `json:"warnings,omitempty"`
	Truncated bool         `json:"truncated,omitempty"`
	Error     string       `json:"error,omitempty"`
}

func readPromQuery(cc *callCtx) (*output, error) {
	q := strings.TrimSpace(cc.a.Query)
	if q == "" {
		return nil, errors.New("query is required")
	}

	sessions, err := cc.r.resolveTargetSessions(cc.a.Cluster, cc.a.Clusters, false)
	if err != nil {
		return nil, err
	}

	isRange := strings.TrimSpace(cc.a.Start) != ""
	var start, end time.Time
	var step time.Duration
	if isRange {
		now := cc.r.o.Now()
		end, err = parsePromTime(cc.a.End, now, now)
		if err != nil {
			return nil, fmt.Errorf("invalid end: %w", err)
		}
		start, err = parsePromTime(cc.a.Start, end, now)
		if err != nil {
			return nil, fmt.Errorf("invalid start: %w", err)
		}
		if !start.Before(end) {
			return nil, errors.New("start must be before end")
		}
		step = defaultPromStep
		if strings.TrimSpace(cc.a.Step) != "" {
			step, err = time.ParseDuration(strings.TrimSpace(cc.a.Step))
			if err != nil || step <= 0 {
				return nil, fmt.Errorf("invalid step %q: must be a positive duration", cc.a.Step)
			}
		}
	}

	limit := cc.a.Limit
	if limit <= 0 {
		limit = defaultPromLimit
	}
	if limit > maxLimit {
		limit = maxLimit
	}

	results := make([]promClusterResult, len(sessions))
	var wg sync.WaitGroup
	for i, s := range sessions {
		wg.Add(1)
		go func(idx int, sess *fleet.Session) {
			defer wg.Done()
			results[idx] = cc.r.queryClusterProm(cc.ctx, sess, q, isRange, start, end, step, limit)
		}(i, s)
	}
	wg.Wait()

	slices.SortFunc(results, func(a, b promClusterResult) int { return strings.Compare(a.Cluster, b.Cluster) })

	raw, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		return nil, err
	}
	return &output{
		text: string(raw),
		note: fmt.Sprintf("%d cluster(s)", len(results)),
	}, nil
}

func (r *Registry) queryClusterProm(
	ctx context.Context,
	sess *fleet.Session,
	q string,
	isRange bool,
	start, end time.Time,
	step time.Duration,
	limit int,
) promClusterResult {
	res := promClusterResult{Cluster: sess.Context()}
	if sess.Health() == fleet.Failed || sess.Health() == fleet.Connecting {
		res.Error = fmt.Sprintf("cluster is %s: %s", sess.Health(), reason(sess))
		return res
	}

	qctx, cancel := context.WithTimeout(ctx, defaultPromTimeout)
	defer cancel()

	if r.o.PromClient != nil {
		pc, err := r.o.PromClient(sess)
		if err != nil {
			res.Error = err.Error()
			return res
		}
		if isRange {
			m, warns, err := pc.Range(qctx, q, start, end, step)
			if err != nil {
				res.Error = err.Error()
				return res
			}
			res.Warnings = warns
			res.Series, res.Truncated = formatMatrix(m, limit)
			return res
		}
		vec, warns, err := pc.Instant(qctx, q, time.Time{})
		if err != nil {
			res.Error = err.Error()
			return res
		}
		res.Warnings = warns
		res.Series, res.Truncated = formatVector(vec, limit)
		return res
	}

	if sess.Conn() == nil {
		res.Error = "cluster is not connected"
		return res
	}

	if !isRange {
		ms := client.NewMetricsServer(sess.Conn())
		vec, err := ms.Query(qctx, q)
		if err != nil {
			res.Error = err.Error()
			return res
		}
		res.Series, res.Truncated = formatVector(vec, limit)
		return res
	}

	// Range query via configured Prometheus spec.
	pc, err := promClientFromConn(sess.Conn())
	if err != nil {
		res.Error = err.Error()
		return res
	}
	m, warns, err := pc.Range(qctx, q, start, end, step)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	res.Warnings = warns
	res.Series, res.Truncated = formatMatrix(m, limit)
	return res
}

func formatVector(vec prom.Vector, limit int) ([]promSeries, bool) {
	truncated := len(vec) > limit
	if truncated {
		vec = vec[:limit]
	}
	out := make([]promSeries, 0, len(vec))
	for _, s := range vec {
		v := s.Value
		ps := promSeries{
			Labels: s.Labels,
			Value:  &v,
		}
		if !s.At.IsZero() {
			ps.At = s.At.UTC().Format(time.RFC3339)
		}
		out = append(out, ps)
	}
	return out, truncated
}

func formatMatrix(m prom.Matrix, limit int) ([]promSeries, bool) {
	truncated := len(m) > limit
	if truncated {
		m = m[:limit]
	}
	out := make([]promSeries, 0, len(m))
	for _, s := range m {
		pts := make([]promPoint, 0, len(s.Points))
		for _, p := range s.Points {
			pts = append(pts, promPoint{
				At:    p.At.UTC().Format(time.RFC3339),
				Value: p.Value,
			})
		}
		out = append(out, promSeries{
			Labels: s.Labels,
			Points: pts,
		})
	}
	return out, truncated
}

func parsePromTime(raw string, ref, now time.Time) (time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "now") {
		return now, nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	if d, err := time.ParseDuration(s); err == nil {
		if d < 0 {
			d = -d
		}
		return ref.Add(-d), nil
	}
	return time.Time{}, fmt.Errorf("expected RFC3339 timestamp or duration, got %q", raw)
}

func (r *Registry) resolveTargetSessions(single string, list []string, defaultAll bool) ([]*fleet.Session, error) {
	if r.o.Fleet == nil {
		return nil, errors.New("no clusters in this session")
	}
	if single != "" && len(list) > 0 {
		return nil, errors.New("pass either cluster or clusters, not both")
	}
	if single != "" {
		sess, err := r.sessionOf(single)
		if err != nil {
			return nil, err
		}
		return []*fleet.Session{sess}, nil
	}
	if len(list) == 0 {
		if !defaultAll {
			return nil, fmt.Errorf("cluster or clusters is required; known: %s", r.known())
		}
		return r.o.Fleet.Sessions(), nil
	}
	if len(list) == 1 && list[0] == "*" {
		return r.o.Fleet.Sessions(), nil
	}
	out := make([]*fleet.Session, 0, len(list))
	seen := make(map[string]bool, len(list))
	for _, name := range list {
		if name == "*" {
			return r.o.Fleet.Sessions(), nil
		}
		if seen[name] {
			continue
		}
		sess, err := r.sessionOf(name)
		if err != nil {
			return nil, err
		}
		seen[name] = true
		out = append(out, sess)
	}
	return out, nil
}

// promClientFromConn builds a prom.Client for range queries from a connection's MetricsSpec.
func promClientFromConn(conn client.Connection) (*prom.Client, error) {
	if conn == nil || conn.Config() == nil {
		return nil, client.ErrNoQuerySource
	}
	spec := conn.Config().MetricsSpec()
	if spec == nil || spec.Kind != client.PrometheusKind {
		return nil, client.ErrNoQuerySource
	}
	timeout := spec.Timeout
	if timeout <= 0 {
		timeout = defaultPromTimeout
	}
	if spec.URL != "" {
		return prom.New(&httpPromDoer{
			baseURL: strings.TrimRight(spec.URL, "/"),
			prefix:  strings.Trim(spec.PathPrefix, "/"),
			hc:      &http.Client{Timeout: timeout},
		}, timeout), nil
	}
	return nil, errors.New("range queries require a configured Prometheus URL")
}

type httpPromDoer struct {
	baseURL string
	prefix  string
	hc      *http.Client
}

func (d *httpPromDoer) Get(ctx context.Context, path string, params url.Values) ([]byte, error) {
	u := d.baseURL
	if d.prefix != "" {
		u += "/" + d.prefix
	}
	u += "/" + strings.TrimLeft(path, "/")
	if len(params) > 0 {
		u += "?" + params.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, http.NoBody)
	if err != nil {
		return nil, err
	}
	resp, err := d.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return body, &prom.StatusError{Status: resp.StatusCode, Msg: resp.Status}
	}
	return body, nil
}

type fleetMetricSummary struct {
	Cluster       string  `json:"cluster"`
	Health        string  `json:"health"`
	MetricsSource string  `json:"metricsSource,omitempty"`
	MetricsState  string  `json:"metricsState,omitempty"`
	TargetsUp     *int    `json:"targetsUp,omitempty"`
	TargetsTotal  *int    `json:"targetsTotal,omitempty"`
	CPUUsagePct   *float64 `json:"cpuUsagePct,omitempty"`
	MemUsagePct   *float64 `json:"memUsagePct,omitempty"`
	Error         string  `json:"error,omitempty"`
}

func readFleetMetrics(cc *callCtx) (*output, error) {
	sessions, err := cc.r.resolveTargetSessions("", cc.a.Clusters, true)
	if err != nil {
		return nil, err
	}

	summaries := make([]fleetMetricSummary, len(sessions))
	var wg sync.WaitGroup
	for i, s := range sessions {
		wg.Add(1)
		go func(idx int, sess *fleet.Session) {
			defer wg.Done()
			summaries[idx] = cc.r.summarizeClusterMetrics(cc.ctx, sess)
		}(i, s)
	}
	wg.Wait()

	slices.SortFunc(summaries, func(a, b fleetMetricSummary) int { return strings.Compare(a.Cluster, b.Cluster) })

	raw, err := json.MarshalIndent(summaries, "", "  ")
	if err != nil {
		return nil, err
	}
	return &output{
		text: string(raw),
		note: fmt.Sprintf("%d cluster(s)", len(summaries)),
	}, nil
}

func (r *Registry) summarizeClusterMetrics(ctx context.Context, sess *fleet.Session) fleetMetricSummary {
	sum := fleetMetricSummary{
		Cluster: sess.Context(),
		Health:  sess.Health().String(),
	}
	if sess.Health() == fleet.Failed || sess.Health() == fleet.Connecting {
		sum.Error = reason(sess)
		return sum
	}

	qctx, cancel := context.WithTimeout(ctx, defaultPromTimeout)
	defer cancel()

	// If a custom PromClient is wired (e.g. in tests), query basic telemetry from it.
	if r.o.PromClient != nil {
		pc, err := r.o.PromClient(sess)
		if err != nil {
			sum.MetricsSource = "none"
			sum.Error = err.Error()
			return sum
		}
		sum.MetricsSource = "prom"
		if vec, _, err := pc.Instant(qctx, "up", time.Time{}); err == nil {
			up, total := 0, len(vec)
			for _, s := range vec {
				if s.Value > 0 {
					up++
				}
			}
			sum.TargetsUp = &up
			sum.TargetsTotal = &total
		} else {
			sum.Error = err.Error()
		}
		return sum
	}

	if sess.Conn() == nil {
		sum.Error = "not connected"
		return sum
	}

	ms := client.NewMetricsServer(sess.Conn())
	st := ms.Status()
	sum.MetricsSource = st.Short()
	if st.Err != nil {
		sum.Error = st.Err.Error()
	}

	if vec, err := ms.Query(qctx, "up"); err == nil {
		up, total := 0, len(vec)
		for _, s := range vec {
			if s.Value > 0 {
				up++
			}
		}
		sum.TargetsUp = &up
		sum.TargetsTotal = &total
	}

	return sum
}
