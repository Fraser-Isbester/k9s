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
}

// fakeQuerier answers the exact strings the prom builders make, and fails the
// test's reading of any other.
type fakeQuerier struct {
	mx       sync.Mutex
	replies  map[string]reply
	queries  []string
	ages     []time.Duration
	single   error
	checks   int
	unwanted []string
}

func newQuerier() *fakeQuerier { return &fakeQuerier{replies: map[string]reply{}} }

func (f *fakeQuerier) on(q string, r reply) *fakeQuerier {
	f.replies[q] = r

	return f
}

func (f *fakeQuerier) QueryAnswer(_ context.Context, q string, maxAge time.Duration) (client.Answer, error) {
	f.mx.Lock()
	defer f.mx.Unlock()

	f.queries = append(f.queries, q)
	f.ages = append(f.ages, maxAge)
	r, ok := f.replies[q]
	if !ok {
		f.unwanted = append(f.unwanted, q)
		return client.Answer{}, errors.New("unexpected query: " + q)
	}
	if r.err != nil {
		return client.Answer{}, r.err
	}

	return client.Answer{Vec: r.vec, At: at, Stale: r.stale}, nil
}

func (f *fakeQuerier) CheckSingleCluster(context.Context) error {
	f.mx.Lock()
	defer f.mx.Unlock()
	f.checks++

	return f.single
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

func status(s client.MetricsStatus) func() client.MetricsStatus {
	return func() client.MetricsStatus { return s }
}

var promStatus = client.MetricsStatus{Kind: client.PrometheusKind}
