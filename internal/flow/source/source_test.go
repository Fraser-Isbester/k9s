// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source_test

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/source"
)

var (
	spec = normalized()
	at   = time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
)

func normalized() client.TrafficSpec {
	s := client.TrafficSpec{Interval: 4 * time.Second, Window: time.Minute, Lookback: time.Hour}

	return s.Normalized()
}

func target() source.Target {
	return source.Target{
		Cluster:  flow.ClusterRef{Name: "alpha", MeshID: "alpha-mesh"},
		Service:  flow.ServiceRef{Namespace: "bookinfo", Name: "reviews"},
		Matchers: `cluster="alpha"`,
		HasProm:  true,

		MeshIDUnique: true,
	}
}

func sel(t *source.Target) prom.TrafficSel {
	return prom.TrafficSel{Namespace: t.Service.Namespace, Service: t.Service.Name, MeshID: t.Cluster.MeshID, Matchers: t.Matchers}
}

// reply is what the fake querier answers a query with.
type reply struct {
	vec   prom.Vector
	stale error
	err   error
	// at is when the answer was fetched, if not at.
	at time.Time
}

// fakeQuerier answers the exact strings the prom builders make, and fails on
// any other. Like the metrics source, it fails a whole batch for one failure,
// and refuses a source of several clusters to a batch that does not tell them
// apart.
type fakeQuerier struct {
	mx       sync.Mutex
	replies  map[string]reply
	batches  []client.Batch
	queries  []string
	several  error
	unwanted []string
}

func newQuerier() *fakeQuerier { return &fakeQuerier{replies: map[string]reply{}} }

func (f *fakeQuerier) on(q string, r reply) *fakeQuerier { //nolint:gocritic // a reply is a value in a test.
	f.replies[q] = r

	return f
}

func (f *fakeQuerier) QueryBatch(_ context.Context, o client.Batch, qq ...string) ([]client.Answer, error) {
	f.mx.Lock()
	defer f.mx.Unlock()

	f.batches = append(f.batches, o)
	f.queries = append(f.queries, qq...)
	if f.several != nil && !o.MixedClusters {
		return nil, f.several
	}
	out := make([]client.Answer, len(qq))
	for i, q := range qq {
		r, ok := f.replies[q]
		if !ok {
			f.unwanted = append(f.unwanted, q)
			return nil, errors.New("unexpected query: " + q)
		}
		if r.err != nil {
			return nil, r.err
		}
		out[i] = client.Answer{Vec: r.vec, At: at, Stale: r.stale}
		if !r.at.IsZero() {
			out[i].At = r.at
		}
	}

	return out, nil
}

func (f *fakeQuerier) count() int {
	f.mx.Lock()
	defer f.mx.Unlock()

	return len(f.queries)
}

func sample(v float64, kv ...string) prom.Sample {
	l := map[string]string{}
	for i := 0; i+1 < len(kv); i += 2 {
		l[kv[i]] = kv[i+1]
	}

	return prom.Sample{Labels: l, Value: v, At: at}
}

// meshed makes the fake answer every query of a service that carries traffic.
func meshed(t *source.Target) *fakeQuerier {
	s := sel(t)
	m := spec.Metrics

	return newQuerier().
		on(prom.TrafficPresent(m, s, spec.Lookback), reply{vec: prom.Vector{sample(1)}}).
		on(prom.TrafficInbound(m, s, spec.Window), reply{vec: prom.Vector{
			sample(30, "source_cluster", "alpha-mesh"), sample(10, "source_cluster", "bravo-mesh"), sample(2, "source_cluster", ""),
		}}).
		on(prom.TrafficErrors(m, s, spec.Window), reply{vec: prom.Vector{sample(2.1, "source_cluster", "alpha-mesh")}}).
		on(prom.TrafficPods(m, s, spec.Window), reply{vec: prom.Vector{
			sample(25, "pod", "reviews-v1-abc-x1"), sample(17, "kubernetes_pod_name", "reviews-v1-abc-x2"), sample(3, "other", "ignored"),
		}}).
		on(prom.TrafficLatency(m, s, spec.Window), reply{vec: prom.Vector{
			sample(12, "q", "p50"), sample(88, "q", "p99"),
		}})
}

func status(s client.MetricsStatus) func() client.MetricsStatus { //nolint:gocritic // a value in a test.
	return func() client.MetricsStatus { return s }
}

var promStatus = client.MetricsStatus{Kind: client.PrometheusKind}
