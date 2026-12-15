// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/gpu"
)

const (
	scopeAll               = "all"
	labelGPUSummary        = "gpu summary"
	labelInferenceMetrics  = "inference metrics"
	errClusterNotConnected = "cluster is not connected"
)

type gpuDomainResult struct {
	Domain      string   `json:"domain"`
	Kind        string   `json:"kind"`
	ID          string   `json:"id,omitempty"`
	Accelerator string   `json:"accelerator,omitempty"`
	Vendor      string   `json:"vendor,omitempty"`
	Nodes       int      `json:"nodes"`
	Total       int      `json:"total"`
	Allocated   int      `json:"allocated"`
	Measured    int      `json:"measured,omitempty"`
	AvgUtilPct  *float64 `json:"avgUtilPct,omitempty"`
	Idle        int      `json:"idle,omitempty"`
	Zombies     int      `json:"zombies,omitempty"`
	Faults      int      `json:"faults,omitempty"`
	Stragglers  int      `json:"stragglers,omitempty"`
}

type gpuDeviceIssue struct {
	Node           string   `json:"node"`
	Index          string   `json:"index,omitempty"`
	Model          string   `json:"model,omitempty"`
	Pod            string   `json:"pod,omitempty"`
	Domain         string   `json:"domain,omitempty"`
	UtilPct        *float64 `json:"utilPct,omitempty"`
	TempC          *float64 `json:"tempC,omitempty"`
	Faults         []string `json:"faults,omitempty"`
	Straggler      bool     `json:"straggler,omitempty"`
	Zombie         bool     `json:"zombie,omitempty"`
	ResourceClaims []string `json:"resourceClaims,omitempty"`
}

type gpuClusterSummary struct {
	Cluster      string            `json:"cluster"`
	Health       string            `json:"health"`
	HasMetrics   bool              `json:"hasMetrics"`
	Total        int               `json:"total"`
	Allocated    int               `json:"allocated"`
	Measured     int               `json:"measured,omitempty"`
	AvgUtilPct   *float64          `json:"avgUtilPct,omitempty"`
	Idle         int               `json:"idle,omitempty"`
	Zombies      int               `json:"zombies,omitempty"`
	Faults       int               `json:"faults,omitempty"`
	Stragglers   int               `json:"stragglers,omitempty"`
	Domains      []gpuDomainResult `json:"domains,omitempty"`
	Issues       []gpuDeviceIssue  `json:"issues,omitempty"`
	MetricsError string            `json:"metricsError,omitempty"`
	Error        string            `json:"error,omitempty"`
}

func readGPUSummary(cc *callCtx) (*output, error) {
	sessions, err := cc.r.resolveTargetSessions(cc.a.Cluster, cc.a.Clusters, true)
	if err != nil {
		return nil, err
	}

	results := make([]gpuClusterSummary, len(sessions))
	var wg sync.WaitGroup
	for i, s := range sessions {
		wg.Add(1)
		go func(idx int, sess *fleet.Session) {
			defer wg.Done()
			results[idx] = cc.r.summarizeClusterGPUs(cc.ctx, sess, cc.a.OnlyIssues)
		}(i, s)
	}
	wg.Wait()

	slices.SortFunc(results, func(a, b gpuClusterSummary) int {
		return strings.Compare(a.Cluster, b.Cluster)
	})

	raw, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		return nil, err
	}

	return &output{
		text: string(raw),
		note: fmt.Sprintf("%d cluster(s)", len(results)),
	}, nil
}

func (r *Registry) summarizeClusterGPUs(ctx context.Context, sess *fleet.Session, onlyIssues bool) gpuClusterSummary {
	res := gpuClusterSummary{
		Cluster: sess.Context(),
		Health:  sess.Health().String(),
	}
	if sess.Health() == fleet.Failed || sess.Health() == fleet.Connecting {
		res.Error = fmt.Sprintf("cluster is %s: %s", sess.Health(), reason(sess))
		return res
	}
	if sess.Factory() == nil {
		res.Error = errClusterNotConnected
		return res
	}

	env := gpu.Env{
		Now:     r.o.Now,
		Timeout: defaultPromTimeout,
	}
	inv := env.Collect(ctx, &gpu.Member{
		Name:    sess.Context(),
		Display: sess.Context(),
		Factory: sess.Factory(),
		Ready:   sess.Health() == fleet.Ready || sess.Health() == fleet.Degraded,
		Health:  sess.Health().String(),
	})
	if inv.Err != nil {
		res.Error = inv.Err.Error()
		return res
	}

	res.HasMetrics = inv.HasSource
	if inv.SourceErr != nil {
		res.MetricsError = inv.SourceErr.Error()
	}

	sum := gpu.Summarize(inv)
	res.Total = sum.Total
	res.Allocated = sum.Alloc
	res.Measured = sum.Measured
	if avg, ok := sum.AvgUtil(); ok {
		v := round1(avg)
		res.AvgUtilPct = &v
	}
	res.Idle = sum.Idle
	res.Zombies = sum.Zombies
	res.Faults = sum.Faults
	res.Stragglers = sum.Stragglers

	domains := gpu.SummarizeDomains(inv.Devices)
	for i := range domains {
		ds := &domains[i]
		if onlyIssues && ds.Faults == 0 && ds.Stragglers == 0 && ds.Zombies == 0 {
			continue
		}
		dr := gpuDomainResult{
			Domain:      ds.Domain.String(),
			Kind:        string(ds.Domain.Kind),
			ID:          ds.Domain.ID,
			Accelerator: ds.Domain.Accelerator,
			Vendor:      ds.Domain.Vendor,
			Nodes:       ds.Nodes,
			Total:       ds.Total,
			Allocated:   ds.Alloc,
			Measured:    ds.Measured,
			Idle:        ds.Idle,
			Zombies:     ds.Zombies,
			Faults:      ds.Faults,
			Stragglers:  ds.Stragglers,
		}
		if ds.Measured > 0 {
			v := round1(ds.AvgUtil)
			dr.AvgUtilPct = &v
		}
		res.Domains = append(res.Domains, dr)
	}

	for i := range inv.Devices {
		d := &inv.Devices[i]
		if len(d.Faults) == 0 && !d.IsStraggler && !d.IsZombie {
			continue
		}
		node := d.NodeName
		if node == "" {
			node = d.Node
		}
		iss := gpuDeviceIssue{
			Node:           node,
			Index:          d.Index,
			Model:          d.Model,
			Pod:            d.Pod,
			Domain:         d.Topology.String(),
			Faults:         slices.Clone(d.Faults),
			Straggler:      d.IsStraggler,
			Zombie:         d.IsZombie,
			ResourceClaims: slices.Clone(d.ResourceClaims),
		}
		if d.Have&client.GPUUtil != 0 {
			v := round1(d.Util)
			iss.UtilPct = &v
		}
		if d.Have&client.GPUTemp != 0 {
			v := round1(d.TempC)
			iss.TempC = &v
		}
		res.Issues = append(res.Issues, iss)
	}

	return res
}

func round1(v float64) float64 {
	return math.Round(v*10) / 10
}

type inferenceMetricResult struct {
	Name      string       `json:"name"`
	Unit      string       `json:"unit"`
	Expr      string       `json:"expr"`
	Series    []promSeries `json:"series,omitempty"`
	Truncated bool         `json:"truncated,omitempty"`
	Error     string       `json:"error,omitempty"`
}

type inferenceEngineResult struct {
	Engine  string                  `json:"engine"`
	Metrics []inferenceMetricResult `json:"metrics"`
}

type inferenceClusterResult struct {
	Cluster string                  `json:"cluster"`
	Engines []inferenceEngineResult `json:"engines,omitempty"`
	Error   string                  `json:"error,omitempty"`
}

func readInferenceMetrics(cc *callCtx) (*output, error) {
	eng := strings.ToLower(strings.TrimSpace(cc.a.Engine))
	var (
		packs []prom.InferencePack
		auto  bool
	)
	if eng == "" || eng == "auto" {
		auto = true
		packs = prom.InferencePacks()
	} else {
		p, ok := prom.InferencePackByEngine(eng)
		if !ok {
			return nil, fmt.Errorf("unsupported inference engine %q (expected auto, vllm, sglang, or trtllm)", cc.a.Engine)
		}
		packs = []prom.InferencePack{p}
	}

	sessions, err := cc.r.resolveTargetSessions(cc.a.Cluster, cc.a.Clusters, true)
	if err != nil {
		return nil, err
	}

	limit := cc.a.Limit
	if limit <= 0 {
		limit = defaultPromLimit
	}
	if limit > maxLimit {
		limit = maxLimit
	}

	results := make([]inferenceClusterResult, len(sessions))
	var wg sync.WaitGroup
	for i, s := range sessions {
		wg.Add(1)
		go func(idx int, sess *fleet.Session) {
			defer wg.Done()
			results[idx] = cc.r.queryClusterInference(cc.ctx, sess, packs, auto, cc.a.Namespace, cc.a.Model, limit)
		}(i, s)
	}
	wg.Wait()

	slices.SortFunc(results, func(a, b inferenceClusterResult) int {
		return strings.Compare(a.Cluster, b.Cluster)
	})

	raw, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		return nil, err
	}

	return &output{
		text: string(raw),
		note: fmt.Sprintf("%d cluster(s)", len(results)),
	}, nil
}

func (r *Registry) queryClusterInference(
	ctx context.Context,
	sess *fleet.Session,
	packs []prom.InferencePack,
	auto bool,
	namespace, model string,
	limit int,
) inferenceClusterResult {
	res := inferenceClusterResult{Cluster: sess.Context()}
	if sess.Health() == fleet.Failed || sess.Health() == fleet.Connecting {
		res.Error = fmt.Sprintf("cluster is %s: %s", sess.Health(), reason(sess))
		return res
	}

	qctx, cancel := context.WithTimeout(ctx, defaultPromTimeout)
	defer cancel()

	scope := promScope(sess)

	// Test / injected PromClient path.
	if r.o.PromClient != nil {
		pc, perr := r.o.PromClient(sess)
		if perr != nil {
			res.Error = perr.Error()
			return res
		}
		for _, pack := range packs {
			engRes, hasData, err := evalPackWithClient(qctx, pc, pack, scope, namespace, model, limit)
			if err != nil {
				res.Error = err.Error()
				return res
			}
			if !auto || hasData {
				res.Engines = append(res.Engines, engRes)
			}
		}
		return res
	}

	if sess.Conn() == nil {
		res.Error = errClusterNotConnected
		return res
	}

	ms := client.DialMetrics(sess.Conn())
	for _, pack := range packs {
		engRes, hasData, err := evalPackWithMetricsServer(qctx, ms, pack, scope, namespace, model, limit)
		if err != nil {
			if errors.Is(err, client.ErrNoQuerySource) {
				res.Error = "no Prometheus/GMP query source configured"
				return res
			}
			res.Error = err.Error()
			return res
		}
		if !auto || hasData {
			res.Engines = append(res.Engines, engRes)
		}
	}

	return res
}

func buildInferenceMatchers(scope, namespace, modelLabel, model string) string {
	var parts []string
	if s := strings.TrimSpace(scope); s != "" {
		parts = append(parts, s)
	}
	if ns := strings.TrimSpace(namespace); ns != "" {
		parts = append(parts, "namespace="+prom.Quote(ns))
	}
	if m := strings.TrimSpace(model); m != "" && modelLabel != "" {
		parts = append(parts, modelLabel+"="+prom.Quote(m))
	}

	return strings.Join(parts, ",")
}

func evalPackWithClient(
	ctx context.Context,
	pc *prom.Client,
	pack prom.InferencePack,
	scope, namespace, model string,
	limit int,
) (inferenceEngineResult, bool, error) {
	matchers := buildInferenceMatchers(scope, namespace, pack.ModelLabel, model)
	queries, err := pack.ScopedMetrics(matchers)
	if err != nil {
		return inferenceEngineResult{}, false, err
	}

	out := inferenceEngineResult{
		Engine:  pack.Engine,
		Metrics: make([]inferenceMetricResult, 0, len(queries)),
	}
	hasData := false
	for _, mq := range queries {
		if scope != "" {
			if serr := prom.Scoped(mq.Expr, scope); serr != nil {
				return inferenceEngineResult{}, false, serr
			}
		}
		mr := inferenceMetricResult{
			Name: mq.Name,
			Unit: mq.Unit,
			Expr: mq.Expr,
		}
		vec, _, err := pc.Instant(ctx, mq.Expr, time.Time{})
		if err != nil {
			mr.Error = err.Error()
		} else {
			mr.Series, mr.Truncated = formatVector(vec, limit)
			if len(mr.Series) > 0 {
				hasData = true
			}
		}
		out.Metrics = append(out.Metrics, mr)
	}

	return out, hasData, nil
}

func evalPackWithMetricsServer(
	ctx context.Context,
	ms *client.MetricsServer,
	pack prom.InferencePack,
	scope, namespace, model string,
	limit int,
) (inferenceEngineResult, bool, error) {
	matchers := buildInferenceMatchers(scope, namespace, pack.ModelLabel, model)
	queries, err := pack.ScopedMetrics(matchers)
	if err != nil {
		return inferenceEngineResult{}, false, err
	}

	exprs := make([]string, len(queries))
	for i, mq := range queries {
		if scope != "" {
			if serr := prom.Scoped(mq.Expr, scope); serr != nil {
				return inferenceEngineResult{}, false, serr
			}
		}
		exprs[i] = mq.Expr
	}

	answers, err := ms.QueryBatch(ctx, client.Batch{}, exprs...)
	if err != nil {
		return inferenceEngineResult{}, false, err
	}

	out := inferenceEngineResult{
		Engine:  pack.Engine,
		Metrics: make([]inferenceMetricResult, 0, len(queries)),
	}
	hasData := false
	for i, mq := range queries {
		mr := inferenceMetricResult{
			Name: mq.Name,
			Unit: mq.Unit,
			Expr: mq.Expr,
		}
		if answers[i].Stale != nil {
			mr.Error = fmt.Sprintf("stale metrics rejected: %v", answers[i].Stale)
		} else {
			mr.Series, mr.Truncated = formatVector(answers[i].Vec, limit)
			if len(mr.Series) > 0 {
				hasData = true
			}
		}
		out.Metrics = append(out.Metrics, mr)
	}

	return out, hasData, nil
}
