// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source

import (
	"context"
	"errors"
	"sync"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/flow"
)

const (
	// noSource is why a cluster whose metrics come from metrics-server has no
	// Istio data: the mesh's series live in Prometheus.
	noSource = "no prometheus source"
	// slow is the reason of a sample that is still being answered.
	slow = "slow: prometheus is still answering"
)

// Istio reads the requests the mesh counted, as the sidecars of the service
// report them to Prometheus, with the destination's report: a request is
// counted once, and by the pod that served it.
type Istio struct {
	// Q is the metrics source of the cluster the source reads.
	Q Querier
	// Spec says what to read and for how long, see client.TrafficSpec.
	Spec client.TrafficSpec
	// Status tells how the metrics source of the cluster is doing. It may be nil.
	Status func() client.MetricsStatus
}

// Basis implements Source.
func (*Istio) Basis() flow.Basis { return flow.BasisRequests }

func (i *Istio) sel(t *Target) prom.TrafficSel {
	return prom.TrafficSel{
		Namespace: t.Service.Namespace,
		Service:   t.Service.Name,
		MeshID:    t.Cluster.MeshID,
		Matchers:  t.Matchers,
	}
}

func (i *Istio) source() string {
	if i.Status == nil {
		return "prom"
	}

	return i.Status().Short()
}

// Probe implements Source. A cluster without a Prometheus is a definite no;
// one that can't be asked, or whose Prometheus holds the series of several
// clusters that can't be told apart, is an error: it must not look like a
// service the mesh does not carry.
func (i *Istio) Probe(ctx context.Context, t Target) (ok bool, why string, err error) {
	if i.Spec.Err != nil {
		return false, "", i.Spec.Err
	}
	if !t.HasProm || i.Q == nil {
		return false, noSource, nil
	}
	if t.Matchers == "" && t.Cluster.MeshID == "" {
		// Nothing tells this cluster's series from another's.
		if err := i.Q.CheckSingleCluster(ctx); err != nil {
			return false, "", err
		}
	}

	spec := i.Spec.Normalized()
	a, err := i.Q.QueryAnswer(ctx, prom.TrafficPresent(spec.Metrics, i.sel(&t), spec.Lookback), 0)
	switch {
	case errors.Is(err, client.ErrNoQuerySource):
		return false, noSource, nil
	case err != nil:
		return false, "", err
	case len(a.Vec) == 0:
		return false, "no " + spec.Metrics.Requests + " for this service", nil
	}

	return true, "", nil
}

// answers are the four readings of a sample.
type answers struct {
	inbound, errs, pods, latency client.Answer
	errIn, errErrs, errPods, errLat error
}

// Sample implements Source.
func (i *Istio) Sample(ctx context.Context, t Target) flow.Sample {
	spec := i.Spec.Normalized()
	sel := i.sel(&t)
	maxAge := spec.Interval / 2

	var (
		a  answers
		wg sync.WaitGroup
	)
	run := func(q string, out *client.Answer, err *error) {
		wg.Go(func() { *out, *err = i.Q.QueryAnswer(ctx, q, maxAge) })
	}
	run(prom.TrafficInbound(spec.Metrics, sel, spec.Window), &a.inbound, &a.errIn)
	run(prom.TrafficErrors(spec.Metrics, sel, spec.Window), &a.errs, &a.errErrs)
	run(prom.TrafficPods(spec.Metrics, sel, spec.Window), &a.pods, &a.errPods)
	run(prom.TrafficLatency(spec.Metrics, sel, spec.Window), &a.latency, &a.errLat)
	wg.Wait()

	src := i.source()
	switch {
	case errors.Is(a.errIn, client.ErrMetricsPending):
		// Not an answer yet: the caller may still hold a good one.
		return flow.Sample{Cluster: t.Cluster, Basis: flow.BasisRequests, State: flow.LanePending, Reason: slow, Source: src}
	case a.errIn != nil:
		return noData(&t, flow.BasisRequests, src, reasonOf(a.errIn))
	}

	s := flow.Sample{
		Cluster: t.Cluster,
		Basis:   flow.BasisRequests,
		State:   flow.LaneLive,
		Source:  src,
		At:      a.inbound.At,
		Inbound: bySource(a.inbound.Vec),
	}
	if a.errErrs == nil {
		s.Errors = bySource(a.errs.Vec)
	}
	if a.errPods == nil {
		s.PerPod = i.byPod(&spec, a.pods.Vec)
	}
	if a.errLat == nil {
		s.P50, s.P99 = latencies(a.latency.Vec)
	}

	for _, st := range []error{a.inbound.Stale, a.errs.Stale, a.pods.Stale, a.latency.Stale} {
		if st != nil {
			s.State, s.Reason = flow.LaneStale, reasonOf(st)
			break
		}
	}

	return s
}

// bySource sums a rate by the cluster the requests came from. The mesh does
// not label a request that came from outside of it: its source is unknown.
func bySource(vec prom.Vector) map[string]float64 {
	out := make(map[string]float64, len(vec))
	for i := range vec {
		src := vec[i].Labels["source_cluster"]
		if src == "" {
			src = flow.UnknownSource
		}
		out[src] += vec[i].Value
	}

	return out
}

func (i *Istio) byPod(spec *client.TrafficSpec, vec prom.Vector) map[string]float64 {
	out := make(map[string]float64, len(vec))
	for j := range vec {
		if pod := spec.Metrics.PodOf(vec[j].Labels); pod != "" {
			out[pod] += vec[j].Value
		}
	}

	return out
}

// latencies picks the median and the 99th percentile out of a vector told
// apart by q. A quantile that is not there is not known.
func latencies(vec prom.Vector) (p50, p99 flow.Measure) {
	for i := range vec {
		switch vec[i].Labels["q"] {
		case "p50":
			p50 = flow.Some(vec[i].Value)
		case "p99":
			p99 = flow.Some(vec[i].Value)
		}
	}

	return p50, p99
}
