// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/source"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func newIstio(q source.Querier) *source.Istio {
	return &source.Istio{Q: q, Spec: spec, Status: status(promStatus)}
}

func TestIstioSample(t *testing.T) {
	tg := target()
	q := meshed(&tg)

	s := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneLive, s.State)
	assert.Empty(t, s.Reason)
	assert.Equal(t, flow.BasisRequests, s.Basis)
	assert.Equal(t, "prom", s.Source)
	assert.Equal(t, at, s.At)
	assert.Equal(t, tg.Cluster, s.Cluster)
	assert.Equal(t, map[string]float64{"alpha-mesh": 30, "bravo-mesh": 10, "": 2}, s.Inbound)
	assert.Equal(t, map[string]float64{"alpha-mesh": 2.1}, s.Errors)
	assert.Equal(t, map[string]float64{"reviews-v1-abc-x1": 25, "reviews-v1-abc-x2": 17}, s.PerPod, "the first pod label that is set wins")
	assert.Equal(t, flow.Some(12), s.P50)
	assert.Equal(t, flow.Some(88), s.P99)
	assert.Empty(t, q.unwanted, "only the queries of the builders are made")
}

// A cluster may be named unknown: what the mesh did not label stays blank, to
// be told apart from it.
func TestIstioUnlabelledSourceIsNotACluster(t *testing.T) {
	tg := target()
	q := meshed(&tg)
	q.on(prom.TrafficInbound(spec.Metrics, sel(&tg), spec.Window), reply{vec: prom.Vector{
		sample(10, "source_cluster", "unknown"), sample(5, "source_cluster", ""), sample(2),
	}})

	s := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, map[string]float64{"unknown": 10, "": 7}, s.Inbound)
}

func TestIstioSampleIsOneBatchOfFreshAnswers(t *testing.T) {
	tg := target()
	q := meshed(&tg)

	newIstio(q).Sample(context.Background(), tg)

	require.Len(t, q.batches, 1, "the status of the source is settled once")
	assert.Equal(t, spec.Interval/2, q.batches[0].MaxAge, "a poller wants answers fresher than the source's TTL")
	assert.True(t, q.batches[0].MixedClusters, "the mesh ID in the selector tells the clusters apart")
	assert.Len(t, q.queries, 4)
}

func TestIstioIdleServiceIsAnObservedZero(t *testing.T) {
	tg := target()
	q := meshed(&tg)
	s := sel(&tg)
	q.on(prom.TrafficInbound(spec.Metrics, s, spec.Window), reply{vec: prom.Vector{sample(0, "source_cluster", "alpha-mesh")}})
	q.on(prom.TrafficErrors(spec.Metrics, s, spec.Window), reply{vec: prom.Vector{}})
	q.on(prom.TrafficPods(spec.Metrics, s, spec.Window), reply{vec: prom.Vector{}})
	q.on(prom.TrafficLatency(spec.Metrics, s, spec.Window), reply{vec: prom.Vector{}})

	smp := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneLive, smp.State)
	assert.Equal(t, map[string]float64{"alpha-mesh": 0}, smp.Inbound)
	assert.NotNil(t, smp.Errors)
	assert.NotNil(t, smp.PerPod)
	assert.False(t, smp.P50.Known(), "an idle service has no latency")
	assert.False(t, smp.P99.Known())
}

// Sidecars that are not scraped any more still pass the probe, which looks
// back far: no series in the window is not a rate of zero.
func TestIstioNoSeriesIsNoDataNotZero(t *testing.T) {
	tg := target()
	q := meshed(&tg)
	q.on(prom.TrafficInbound(spec.Metrics, sel(&tg), spec.Window), reply{vec: prom.Vector{}})

	s := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneNoData, s.State)
	assert.Equal(t, "no istio_requests_total in the window", s.Reason)
	assert.Nil(t, s.Inbound)
	assert.False(t, s.P50.Known())
}

// An answer served stale from the cache, and empty, says what was seen before
// the source failed: it is not that the service is absent, nor idle.
func TestIstioStaleEmptyInboundIsAFailureNotAbsence(t *testing.T) {
	tg := target()
	q := meshed(&tg)
	q.on(prom.TrafficInbound(spec.Metrics, sel(&tg), spec.Window), reply{vec: prom.Vector{}, stale: errors.New("connection refused")})

	s := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneFailed, s.State)
	assert.Equal(t, "prometheus: connection refused", s.Reason)
	assert.Nil(t, s.Inbound)
}

func TestIstioStaleEmptyAnswersAreNotZeroes(t *testing.T) {
	tg := target()
	q := meshed(&tg)
	cause := errors.New("connection refused")
	q.on(prom.TrafficErrors(spec.Metrics, sel(&tg), spec.Window), reply{vec: prom.Vector{}, stale: cause})
	q.on(prom.TrafficPods(spec.Metrics, sel(&tg), spec.Window), reply{vec: prom.Vector{}, stale: cause})
	q.on(prom.TrafficLatency(spec.Metrics, sel(&tg), spec.Window), reply{vec: prom.Vector{}, stale: cause})

	s := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneStale, s.State)
	assert.NotEmpty(t, s.Inbound)
	assert.Nil(t, s.Errors, "what was not read is not an error rate of zero")
	assert.Nil(t, s.PerPod)
	assert.False(t, s.P50.Known())
}

func TestIstioProbeStaleEmptyAnswerIsAnErrorNotAbsence(t *testing.T) {
	tg := target()
	q := newQuerier().on(prom.TrafficPresent(spec.Metrics, sel(&tg), spec.Lookback),
		reply{vec: prom.Vector{}, stale: errors.New("connection refused")})

	ok, why, err := newIstio(q).Probe(context.Background(), tg)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "connection refused")
	assert.False(t, ok)
	assert.Empty(t, why, "it is not a service the mesh does not carry")
}

func TestIstioProbeStaleAnswerWithFiguresStillSpeaks(t *testing.T) {
	tg := target()
	q := newQuerier().on(prom.TrafficPresent(spec.Metrics, sel(&tg), spec.Lookback),
		reply{vec: prom.Vector{sample(1)}, stale: errors.New("connection refused")})

	ok, _, err := newIstio(q).Probe(context.Background(), tg)

	require.NoError(t, err)
	assert.True(t, ok)
}

func TestIstioSampleIsAsOldAsTheOldestAnswer(t *testing.T) {
	tg := target()
	q := meshed(&tg)
	old := at.Add(-9 * time.Second)
	q.on(prom.TrafficPods(spec.Metrics, sel(&tg), spec.Window), reply{
		vec: prom.Vector{sample(25, "pod", "reviews-v1-abc-x1")}, at: old,
		stale: errors.New("connection refused"),
	})
	q.on(prom.TrafficLatency(spec.Metrics, sel(&tg), spec.Window), reply{vec: prom.Vector{sample(12, "q", "p50")}, at: at.Add(-3 * time.Second)})

	s := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, old, s.At, "the first answer is not the age of the batch")
	assert.Equal(t, flow.LaneStale, s.State, "a stale answer in the batch, not only the first, tells")
}

func TestIstioStaleAnswerMakesTheSampleStale(t *testing.T) {
	tg := target()
	q := meshed(&tg)
	q.on(prom.TrafficInbound(spec.Metrics, sel(&tg), spec.Window), reply{
		vec:   prom.Vector{sample(30, "source_cluster", "alpha-mesh")},
		stale: fmt.Errorf("metrics source prometheus on %q: %w", "alpha", errors.New("connection refused")),
	})

	s := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneStale, s.State)
	assert.Equal(t, "prometheus: connection refused", s.Reason)
	assert.Equal(t, map[string]float64{"alpha-mesh": 30}, s.Inbound, "the last good answer is kept")
}

func TestIstioPendingIsNotAnAnswer(t *testing.T) {
	tg := target()
	q := meshed(&tg)
	q.on(prom.TrafficInbound(spec.Metrics, sel(&tg), spec.Window), reply{err: client.ErrMetricsPending})

	s := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, flow.LanePending, s.State)
	assert.Contains(t, s.Reason, "slow")
	assert.Nil(t, s.Inbound)
}

func TestIstioFailureIsFailedWithItsReason(t *testing.T) {
	tg := target()
	q := meshed(&tg)
	q.on(prom.TrafficInbound(spec.Metrics, sel(&tg), spec.Window),
		reply{err: fmt.Errorf("metrics source x: %w", &prom.APIError{Status: 503, Type: "execution", Msg: "injected failure"})})

	s := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneFailed, s.State)
	assert.Equal(t, "prometheus: execution: injected failure", s.Reason)
	assert.Nil(t, s.Inbound, "nothing is said of the traffic")
}

func TestIstioOneFailedQueryFailsTheSample(t *testing.T) {
	tg := target()
	q := meshed(&tg)
	q.on(prom.TrafficErrors(spec.Metrics, sel(&tg), spec.Window), reply{err: errors.New("boom")})

	s := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneFailed, s.State)
	assert.Equal(t, "prometheus: boom", s.Reason)
	assert.Nil(t, s.Inbound, "nothing is said of a lane that is half read")
}

func TestIstioProbe(t *testing.T) {
	tg0 := target()
	present := prom.TrafficPresent(spec.Metrics, sel(&tg0), spec.Lookback)

	uu := map[string]struct {
		q   func() *fakeQuerier
		t   func(source.Target) source.Target
		ok  bool
		why string
		err string
	}{
		"positive": {
			q:  func() *fakeQuerier { return newQuerier().on(present, reply{vec: prom.Vector{sample(1)}}) },
			ok: true,
		},
		"negative": {
			q:   func() *fakeQuerier { return newQuerier().on(present, reply{vec: prom.Vector{}}) },
			why: "no istio_requests_total for this service",
		},
		"no prometheus": {
			q:   newQuerier,
			t:   func(t source.Target) source.Target { t.HasProm = false; return t },
			err: "none bound",
		},
		"source runs no queries": {
			q:   func() *fakeQuerier { return newQuerier().on(present, reply{err: client.ErrNoQuerySource}) },
			err: "none bound",
		},
		"discovery denied": {
			q: func() *fakeQuerier {
				return newQuerier().on(present, reply{err: &client.DiscoveryError{
					Listing: apierrors.NewForbidden(schema.GroupResource{Resource: "services"}, "", errors.New("no")),
					Failed:  []client.CandidateFailure{{Ref: client.ServiceRef{Namespace: "monitoring", Name: "prometheus-k8s"}, Cause: "forbidden"}},
					Tried:   3,
				}})
			},
			err: "discovery: list services forbidden; forbidden: monitoring/prometheus-k8s; 2 not found",
		},
		"error": {
			q:   func() *fakeQuerier { return newQuerier().on(present, reply{err: errors.New("connection refused")}) },
			err: "connection refused",
		},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			tg := target()
			if u.t != nil {
				tg = u.t(tg)
			}
			ok, why, err := newIstio(u.q()).Probe(context.Background(), tg)

			if u.err != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), u.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, u.ok, ok)
			assert.Equal(t, u.why, why)
		})
	}
}

func TestIstioProbeTellsClustersApartByTheMeshID(t *testing.T) {
	tg := target()
	tg.Matchers = ""
	q := newQuerier().on(prom.TrafficPresent(spec.Metrics, sel(&tg), spec.Lookback), reply{vec: prom.Vector{sample(1)}})
	q.several = errors.New("matchers required")

	ok, why, err := newIstio(q).Probe(context.Background(), tg)

	require.NoError(t, err)
	assert.True(t, ok)
	assert.Empty(t, why)
	assert.True(t, q.batches[0].MixedClusters)
}

func TestIstioWithoutMeshIDRefusesASourceOfSeveralClusters(t *testing.T) {
	tg := target()
	tg.Matchers, tg.Cluster.MeshID = "", ""
	q := newQuerier()
	q.several = errors.New("metrics source prometheus: matchers required: series from several clusters")

	ok, _, err := newIstio(q).Probe(context.Background(), tg)
	require.Error(t, err)
	assert.False(t, ok)

	s := newIstio(q).Sample(context.Background(), tg)
	assert.Equal(t, flow.LaneFailed, s.State)
	assert.Contains(t, s.Reason, "matchers required")
	assert.False(t, q.batches[0].MixedClusters)
}

// Two clusters that report the same mesh ID, as Istio's default does, can't be
// told apart by it: a source of several clusters must be refused, not read as
// if both lanes were one.
func TestIstioSharedMeshIDDoesNotTellClustersApart(t *testing.T) {
	tg := target()
	tg.Matchers, tg.MeshIDUnique = "", false
	q := meshed(&tg)
	q.several = errors.New("metrics source prometheus: matchers required: series from several clusters")

	_, _, err := newIstio(q).Probe(context.Background(), tg)
	require.Error(t, err)

	s := newIstio(q).Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneFailed, s.State)
	assert.Contains(t, s.Reason, "matchers required")
	assert.Nil(t, s.Inbound)
	for _, b := range q.batches {
		assert.False(t, b.MixedClusters)
	}
}

func TestIstioProbeFailsVisiblyOnABadSpec(t *testing.T) {
	tg := target()
	bad := &source.Istio{Q: newQuerier(), Spec: client.TrafficSpec{Err: errors.New("metrics.traffic.window: bad")}}

	_, _, err := bad.Probe(context.Background(), tg)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "metrics.traffic.window")
}

// With no mesh ID and no matchers the selector names no cluster. A source that
// is one cluster's is read as before; one that holds the service on several is
// refused, though nothing else tells that it does: the readings would be the
// total of them all, shown as this cluster's.
func TestIstioUnscopedSampleIsRefusedWhenTheServiceIsOnSeveralClusters(t *testing.T) {
	tg := target()
	tg.Matchers, tg.Cluster.MeshID = "", ""
	guard := prom.TrafficDestinations(spec.Metrics, sel(&tg), spec.Window)

	q := meshed(&tg).on(guard, reply{vec: prom.Vector{sample(1)}})
	s := newIstio(q).Sample(context.Background(), tg)
	assert.Equal(t, flow.LaneLive, s.State, "one cluster: its own")
	assert.Contains(t, q.queries, guard)

	q = meshed(&tg).on(guard, reply{vec: prom.Vector{sample(3)}})
	s = newIstio(q).Sample(context.Background(), tg)
	assert.Equal(t, flow.LaneFailed, s.State)
	assert.Contains(t, s.Reason, "matchers required")
	assert.Nil(t, s.Inbound, "nothing of the total is shown")

	// A selector that names the cluster needs no such question.
	scoped := target()
	q = meshed(&scoped)
	s = newIstio(q).Sample(context.Background(), scoped)
	assert.Equal(t, flow.LaneLive, s.State)
	assert.Len(t, q.queries, 4)
}

// The source answered, and holds no series of the service: it carries nothing
// there. That is not what a cluster with nothing to ask says.
func TestIstioNoSeriesIsAnAnswerOfTheSource(t *testing.T) {
	tg := target()
	q := meshed(&tg)
	q.on(prom.TrafficInbound(spec.Metrics, sel(&tg), spec.Window), reply{vec: prom.Vector{}})

	s := newIstio(q).Sample(context.Background(), tg)

	assert.True(t, s.NoSeries)
}

func TestIstioWithoutPrometheusHasNotAnswered(t *testing.T) {
	tg := target()
	tg.HasProm = false

	s := newIstio(newQuerier()).Sample(context.Background(), tg)

	require.Equal(t, flow.LaneNoData, s.State)
	assert.False(t, s.NoSeries, "nothing was asked, so nothing was said")
}

func TestIstioThatReadsHasNoNoSeries(t *testing.T) {
	tg := target()
	q := meshed(&tg)

	s := newIstio(q).Sample(context.Background(), tg)

	require.Equal(t, flow.LaneLive, s.State)
	assert.False(t, s.NoSeries)
}
