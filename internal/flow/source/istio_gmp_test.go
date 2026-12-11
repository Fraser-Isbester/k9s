// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/source"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	gmpRef   = client.GKERef{Project: "acme-prod", Location: "us-east1", Cluster: "apps-1"}
	gmpSpec  = withWindow(client.GMPMinWindow)
	gmpState = client.MetricsStatus{Kind: client.PrometheusKind, Label: "gmp"}
)

func withWindow(w time.Duration) client.TrafficSpec {
	s := spec
	s.Window = w

	return s
}

// gmpTarget is a cluster that k9s.metrics binds to nothing: what the target
// says of a binding is not about the GMP source.
func gmpTarget() source.Target {
	t := target()
	t.HasProm, t.Matchers = false, ""

	return t
}

func gmpSource(q source.Querier) *source.Istio {
	return &source.Istio{Q: q, Spec: gmpSpec, Status: status(gmpState), Own: true, Matchers: gmpRef.Matchers()}
}

// gmpMeshed makes the fake answer every query of a service the mesh carries,
// scoped to the cluster of GMP.
func gmpMeshed(t *source.Target) *fakeQuerier {
	s := sel(t)
	s.Matchers = gmpRef.Matchers()
	m := gmpSpec.Metrics

	return newQuerier().
		on(prom.TrafficPresent(m, s, gmpSpec.Lookback), reply{vec: prom.Vector{sample(1)}}).
		on(prom.TrafficInbound(m, s, gmpSpec.Window), reply{vec: prom.Vector{sample(30, "source_cluster", "alpha-mesh")}}).
		on(prom.TrafficErrors(m, s, gmpSpec.Window), reply{vec: prom.Vector{}}).
		on(prom.TrafficPods(m, s, gmpSpec.Window), reply{vec: prom.Vector{sample(30, "pod", "reviews-v1-x")}}).
		on(prom.TrafficLatency(m, s, gmpSpec.Window), reply{vec: prom.Vector{sample(12, "q", "p50")}})
}

func TestGMPSourceSamplesLiveTraffic(t *testing.T) {
	tg := gmpTarget()
	q := gmpMeshed(&tg)

	s := &source.Strategy{Tiers: []source.Source{gmpSource(q), newIstio(newQuerier())}}
	got := s.Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneLive, got.State, got.Reason)
	assert.Equal(t, "gmp", got.Source, "the lane says where its numbers come from")
	assert.Equal(t, map[string]float64{"alpha-mesh": 30}, got.Inbound)
	assert.Equal(t, client.GMPMinWindow, got.Window, "and the window it read with")
	assert.Empty(t, q.unwanted)
}

// A cluster's lane only ever shows its own series, and the rates have enough
// samples in them, in every query that is made.
func TestGMPSourceScopesEveryQueryAndReadsALongWindow(t *testing.T) {
	tg := gmpTarget()
	q := gmpMeshed(&tg)
	g := gmpSource(q)

	ok, _, err := g.Probe(context.Background(), tg)
	require.NoError(t, err)
	require.True(t, ok)
	g.Sample(context.Background(), tg)

	require.Len(t, q.queries, 5)
	for _, qu := range q.queries {
		assert.Contains(t, qu, `cluster="apps-1",location="us-east1",project_id="acme-prod"`, qu)
		if strings.Contains(qu, "rate(") || strings.Contains(qu, "increase(") {
			assert.Contains(t, qu, "[4m]", qu)
			assert.NotContains(t, qu, "[1m]", qu)
		}
	}
	long := 0
	for _, qu := range q.queries {
		if strings.Contains(qu, "[4m]") {
			long++
		}
	}
	assert.Equal(t, 4, long, "the four readings of the sample use the long window")
	assert.NoError(t, prom.ValidMatchers(gmpRef.Matchers()))
}

// The matchers of a bound source are not those of GMP, nor the other way round.
func TestGMPSourceIgnoresWhatTheTargetSaysOfItsBinding(t *testing.T) {
	tg := target() // HasProm and its own matchers: the binding of the cluster
	q := gmpMeshed(&tg)

	got := gmpSource(q).Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneLive, got.State, got.Reason)
	for _, qu := range q.queries {
		assert.NotContains(t, qu, `cluster="alpha"`)
	}
}

func TestGMPSourceNotAClusterOfGKE(t *testing.T) {
	tg := gmpTarget()
	bound := newIstio(newQuerier())
	s := &source.Strategy{Tiers: []source.Source{gmpSource(client.NewGMPQuerier(nil)), bound}}

	got := s.Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneNoData, got.State, "nothing went wrong: there is nothing here")
	assert.Equal(t, "no Prometheus reachable for this cluster (tried: GMP: not a GKE context; k9s.metrics: none bound, discovery off)", got.Reason)
}

func TestGMPSourceWithoutCredentials(t *testing.T) {
	tg := gmpTarget()
	const phrase = "GMP: no Google credentials (run: gcloud auth application-default login)"
	q := newQuerier().on(prom.TrafficPresent(gmpSpec.Metrics, gmpSel(&tg), gmpSpec.Lookback),
		reply{err: &client.GMPError{Kind: client.GMPNoCredentials, Phrase: phrase}})
	s := &source.Strategy{Tiers: []source.Source{gmpSource(q), newIstio(newQuerier())}}

	got := s.Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneFailed, got.State, "something is wrong where it was tried")
	assert.Equal(t, "no Prometheus reachable for this cluster (tried: "+phrase+"; k9s.metrics: none bound, discovery off)", got.Reason)
}

func gmpSel(t *source.Target) prom.TrafficSel {
	s := sel(t)
	s.Matchers = gmpRef.Matchers()

	return s
}

// A source that answered, and refused, is a lane that failed with the reason.
func TestGMPSourceThatRefuses(t *testing.T) {
	uu := map[string]struct{ phrase, want string }{
		"forbidden": {
			phrase: "GMP: forbidden: needs monitoring.timeSeries.list on project acme-prod",
			want:   "GMP: forbidden: needs monitoring.timeSeries.list on project acme-prod",
		},
		"expired":     {phrase: "GMP: Google credentials expired (run: gcloud auth application-default login)", want: "GMP: Google credentials expired (run: gcloud auth application-default login)"},
		"http status": {phrase: "GMP: http status 404", want: "GMP: http status 404"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			tg := gmpTarget()
			kind := client.GMPFailed
			if k == "expired" {
				kind = client.GMPNoCredentials
			}
			q := newQuerier().on(prom.TrafficPresent(gmpSpec.Metrics, gmpSel(&tg), gmpSpec.Lookback),
				reply{err: &client.GMPError{Kind: kind, Phrase: u.phrase}})
			bound := newIstio(newQuerier())
			s := &source.Strategy{Tiers: []source.Source{gmpSource(q), bound}}

			got := s.Sample(context.Background(), tg)

			assert.Equal(t, flow.LaneFailed, got.State)
			if k == "expired" {
				assert.Contains(t, got.Reason, u.want)
			} else {
				assert.Equal(t, u.want, got.Reason)
			}
		})
	}
}

// What a source that answered, and holds nothing of the service, says is the
// same as it is for any Prometheus: it is not unreachable.
func TestGMPSourceWithoutSeriesForTheService(t *testing.T) {
	tg := gmpTarget()
	q := newQuerier().on(prom.TrafficPresent(gmpSpec.Metrics, gmpSel(&tg), gmpSpec.Lookback), reply{vec: prom.Vector{}})
	s := &source.Strategy{Tiers: []source.Source{gmpSource(q), newIstio(newQuerier())}}

	got := s.Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneNoData, got.State)
	assert.Equal(t, "no istio_requests_total for this service", got.Reason)
}

// A GMP that fails after it spoke is a lane that failed, with its phrase.
func TestGMPSourceFailingAfterItSpoke(t *testing.T) {
	tg := gmpTarget()
	q := gmpMeshed(&tg)
	g := gmpSource(q)
	now := time.Now()
	s := &source.Strategy{Tiers: []source.Source{g}, Now: func() time.Time { return now }}
	require.Equal(t, flow.LaneLive, s.Sample(context.Background(), tg).State)

	q.on(prom.TrafficInbound(gmpSpec.Metrics, gmpSel(&tg), gmpSpec.Window),
		reply{err: &client.GMPError{Phrase: "GMP: forbidden: needs monitoring.timeSeries.list on project acme-prod"}})
	got := s.Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneFailed, got.State)
	assert.Equal(t, "gmp", got.Source)
	assert.Equal(t, "GMP: forbidden: needs monitoring.timeSeries.list on project acme-prod", got.Reason, "no prometheus: prefix over a phrase that names its source")
}

// The bound source keeps the window that was configured.
func TestBoundSourceKeepsTheConfiguredWindow(t *testing.T) {
	tg := target()
	q := meshed(&tg)

	got := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, time.Minute, got.Window)
}

// A source whose series move slowly is not asked again for as long as it
// says its answers hold, however often the view samples.
func TestSourceIsNotAskedAgainWhileItsAnswerHolds(t *testing.T) {
	tg := gmpTarget()
	q := gmpMeshed(&tg)
	src := gmpSource(q)
	src.FreshFor = 15 * time.Second

	require.Equal(t, flow.LaneLive, src.Sample(context.Background(), tg).State)

	require.NotEmpty(t, q.batches)
	assert.Equal(t, 15*time.Second, q.batches[len(q.batches)-1].MaxAge)
}
