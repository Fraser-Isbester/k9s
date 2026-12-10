// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/source"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tier is a source that answers as told, and counts what it is asked.
type tier struct {
	basis   flow.Basis
	ok      bool
	why     string
	err     error
	probes  int
	samples int
	// none is set for a tier that has nothing to sample.
	none bool
	// down is set for a tier whose sample fails.
	down bool
}

func (t *tier) Basis() flow.Basis { return t.basis }

func (t *tier) Probe(context.Context, source.Target) (ok bool, why string, err error) {
	t.probes++

	return t.ok, t.why, t.err
}

func (t *tier) Sample(_ context.Context, tg source.Target) flow.Sample { //nolint:gocritic // a value is what the interface passes, and nothing changes it.
	t.samples++
	if t.down {
		return flow.Sample{Cluster: tg.Cluster, Basis: t.basis, State: flow.LaneFailed, Source: "tier", Reason: "tier down"}
	}
	if t.none {
		return flow.Sample{Cluster: tg.Cluster, Basis: t.basis, State: flow.LaneNoData, Source: "tier"}
	}

	return flow.Sample{Cluster: tg.Cluster, Basis: t.basis, State: flow.LaneLive, Source: "tier"}
}

func TestStrategyTakesTheFirstTierThatCanSpeak(t *testing.T) {
	first := &tier{basis: flow.BasisRequests, why: "none here"}
	second := &tier{basis: flow.BasisCPU, ok: true}
	third := &tier{basis: flow.BasisIngress, ok: true}
	s := &source.Strategy{Tiers: []source.Source{first, second, third}}

	got := s.Sample(context.Background(), target())

	assert.Equal(t, flow.BasisCPU, got.Basis)
	assert.Equal(t, 1, first.probes)
	assert.Zero(t, first.samples)
	assert.Equal(t, 1, second.samples)
	assert.Zero(t, third.probes, "later tiers are not asked")
}

func TestStrategyDoesNotFallBackOnAProbeError(t *testing.T) {
	first := &tier{basis: flow.BasisRequests, err: errors.New("connection refused")}
	second := &tier{basis: flow.BasisCPU, ok: true}
	s := &source.Strategy{Tiers: []source.Source{first, second}}

	got := s.Sample(context.Background(), target())

	assert.Equal(t, flow.LaneFailed, got.State)
	assert.Equal(t, "prometheus: connection refused", got.Reason)
	assert.Equal(t, flow.BasisRequests, got.Basis, "the lane keeps the meaning it has")
	assert.Zero(t, second.probes, "a lane whose probe failed must not turn into another kind of lane")
	assert.Zero(t, second.samples)
}

// A probe that is still being answered says nothing about the service: the lane
// is pending, so that whoever holds a good sample may go on showing it.
func TestStrategyProbeStillPendingIsPendingNotNoData(t *testing.T) {
	first := &tier{basis: flow.BasisRequests, err: client.ErrMetricsPending}
	s := &source.Strategy{Tiers: []source.Source{first}}

	got := s.Sample(context.Background(), target())

	assert.Equal(t, flow.LanePending, got.State)
	assert.Equal(t, flow.BasisRequests, got.Basis)
	assert.Contains(t, got.Reason, "slow")
	assert.Zero(t, first.samples)

	first.err, first.ok = nil, true
	assert.Equal(t, flow.LaneLive, s.Sample(context.Background(), target()).State, "it is asked again")
}

func TestStrategyAsksAgainAfterAProbeError(t *testing.T) {
	first := &tier{basis: flow.BasisRequests, err: errors.New("boom")}
	s := &source.Strategy{Tiers: []source.Source{first}}

	s.Sample(context.Background(), target())
	first.err, first.ok = nil, true
	got := s.Sample(context.Background(), target())

	assert.Equal(t, flow.LaneLive, got.State)
	assert.Equal(t, 2, first.probes, "a failure is not remembered")
}

// A tier that could speak keeps its say when it can't be probed again: what it
// still serves of its last readings is shown, as stale, until it lets go.
func TestStrategySamplesTheChosenTierWhenTheReprobeFails(t *testing.T) {
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	a := &tier{basis: flow.BasisRequests, ok: true}
	s := &source.Strategy{Tiers: []source.Source{a}, ProbeTTL: time.Minute, Now: func() time.Time { return now }}
	s.Sample(context.Background(), target())

	now = now.Add(time.Minute)
	a.err = errors.New("connection refused")
	got := s.Sample(context.Background(), target())

	assert.Equal(t, flow.LaneLive, got.State, "what the tier says of itself, not a failure of its own making")
	assert.Equal(t, 2, a.samples)
	assert.Equal(t, 1, a.probes, "it has readings: it is not probed to learn that it can speak")
}

func TestStrategyReprobeErrorOfAnotherTierStaysFailed(t *testing.T) {
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	first := &tier{basis: flow.BasisRequests, why: "none here"}
	second := &tier{basis: flow.BasisCPU, ok: true}
	s := &source.Strategy{Tiers: []source.Source{first, second}, ProbeTTL: time.Minute, Now: func() time.Time { return now }}
	s.Sample(context.Background(), target())

	now = now.Add(time.Minute)
	first.err = errors.New("connection refused")
	got := s.Sample(context.Background(), target())

	assert.Equal(t, flow.LaneFailed, got.State)
	assert.Equal(t, 1, second.samples, "the tier that was chosen is not the one that failed to answer")
}

func TestStrategyNoTierCanSpeak(t *testing.T) {
	a := &tier{basis: flow.BasisRequests, why: "no prometheus source"}
	b := &tier{basis: flow.BasisCPU, why: "no metrics"}
	s := &source.Strategy{Tiers: []source.Source{a, b}}

	got := s.Sample(context.Background(), target())

	assert.Equal(t, flow.LaneNoData, got.State)
	assert.Equal(t, "no prometheus source; no metrics", got.Reason)
	assert.Equal(t, target().Cluster, got.Cluster)
}

func TestStrategyWithoutTiersSaysSo(t *testing.T) {
	got := (&source.Strategy{}).Sample(context.Background(), target())

	assert.Equal(t, flow.LaneNoData, got.State)
	assert.NotEmpty(t, got.Reason)
}

func TestStrategyRemembersProbesUntilTheTTL(t *testing.T) {
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	a := &tier{basis: flow.BasisRequests, why: "none here"}
	second := &tier{basis: flow.BasisCPU, ok: true}
	s := &source.Strategy{Tiers: []source.Source{a, second}, ProbeTTL: time.Minute, Now: func() time.Time { return now }}

	s.Sample(context.Background(), target())
	s.Sample(context.Background(), target())
	assert.Equal(t, 1, a.probes)
	assert.Equal(t, 2, second.samples)

	now = now.Add(time.Minute)
	second.ok = false
	s.Sample(context.Background(), target())
	assert.Equal(t, 2, a.probes, "probed again once the outcome is old")
}

// The preferred tier that goes on having readings is not probed again: its
// sample says as much, in one round of queries a poll instead of two.
func TestStrategyDoesNotProbeThePreferredTierThatSpeaks(t *testing.T) {
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	a := &tier{basis: flow.BasisRequests, ok: true}
	s := &source.Strategy{Tiers: []source.Source{a}, ProbeTTL: time.Minute, Now: func() time.Time { return now }}
	s.Sample(context.Background(), target())

	for range 3 {
		now = now.Add(time.Minute)
		s.Sample(context.Background(), target())
	}
	assert.Equal(t, 1, a.probes)
	assert.Equal(t, 4, a.samples)

	// With nothing to sample it is probed again, and may be given up.
	now = now.Add(time.Minute)
	a.none, a.ok, a.why = true, false, "gone"
	got := s.Sample(context.Background(), target())
	assert.Equal(t, 2, a.probes)
	assert.Equal(t, flow.LaneNoData, got.State)
	assert.Equal(t, "gone", got.Reason)
}

func TestStrategyRemembersANegativeProbeToo(t *testing.T) {
	a := &tier{basis: flow.BasisRequests, why: "nope"}
	s := &source.Strategy{Tiers: []source.Source{a}}

	s.Sample(context.Background(), target())
	got := s.Sample(context.Background(), target())

	assert.Equal(t, 1, a.probes)
	assert.Equal(t, "nope", got.Reason)
}

func TestStrategyKeepsClustersApart(t *testing.T) {
	a := &tier{basis: flow.BasisRequests, ok: true}
	s := &source.Strategy{Tiers: []source.Source{a}}
	other := target()
	other.Cluster.Name = "bravo"

	s.Sample(context.Background(), target())
	s.Sample(context.Background(), other)

	assert.Equal(t, 2, a.probes, "what holds for one cluster says nothing of another")
}

func TestStrategyOverIstioWithoutPrometheus(t *testing.T) {
	tg := target()
	tg.HasProm = false
	q := newQuerier()
	s := &source.Strategy{Tiers: []source.Source{&source.Istio{Q: q, Spec: spec, Status: status(client.MetricsStatus{})}}}

	got := s.Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneNoData, got.State)
	assert.Equal(t, "no prometheus source", got.Reason)
	assert.Zero(t, q.count(), "a cluster without Prometheus is not queried")
}

func TestStrategyOverIstioNegativeProbe(t *testing.T) {
	tg := target()
	q := newQuerier().on(prom.TrafficPresent(spec.Metrics, sel(&tg), spec.Lookback), reply{vec: prom.Vector{}})
	s := &source.Strategy{Tiers: []source.Source{newIstio(q)}}

	got := s.Sample(context.Background(), tg)

	require.Equal(t, flow.LaneNoData, got.State)
	assert.Contains(t, got.Reason, "istio_requests_total")
}

// A cluster whose Prometheus binding was removed has no source to read,
// whatever tier spoke for it before: the lane has no data, and the source it
// was bound to is not asked again.
func TestStrategyOverIstioUnboundPrometheusIsNoData(t *testing.T) {
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	tg := target()
	q := meshed(&tg)
	s := &source.Strategy{Tiers: []source.Source{newIstio(q)}, ProbeTTL: time.Minute, Now: func() time.Time { return now }}
	require.Equal(t, flow.LaneLive, s.Sample(context.Background(), tg).State)

	now = now.Add(time.Minute)
	tg.HasProm = false
	before := q.count()
	got := s.Sample(context.Background(), tg)

	assert.Equal(t, flow.LaneNoData, got.State)
	assert.Equal(t, "no prometheus source", got.Reason)
	assert.Equal(t, before, q.count(), "the source that was unbound is not queried")
}

func TestStrategyAsksThePreferredTierFirstAgainAfterAStandIn(t *testing.T) {
	first := &tier{basis: flow.BasisRequests, err: errors.New("timeout")}
	second := &tier{basis: flow.BasisRequests, ok: true}
	s := &source.Strategy{Tiers: []source.Source{first, second}}

	s.Sample(context.Background(), target())
	require.Equal(t, 1, second.samples, "the stand-in spoke")

	first.err, first.ok = nil, true
	s.Sample(context.Background(), target())

	assert.Equal(t, 1, first.samples, "one failed read does not cost the preferred tier its place")
	assert.Equal(t, 1, second.samples)
}

func TestStrategyTellsThePreferredTiersFailureWhenTheStandInFailsToo(t *testing.T) {
	first := &tier{basis: flow.BasisRequests, err: errors.New("connection refused")}
	second := &tier{basis: flow.BasisRequests, ok: true, down: true}
	s := &source.Strategy{Tiers: []source.Source{first, second}}

	got := s.Sample(context.Background(), target())

	assert.Equal(t, flow.LaneFailed, got.State)
	assert.Equal(t, "prometheus: connection refused", got.Reason)
}

func TestStrategyHasAStandInSpeakWhenTheChosenTierStopsAnswering(t *testing.T) {
	first := &tier{basis: flow.BasisRequests, ok: true}
	second := &tier{basis: flow.BasisRequests, ok: true}
	s := &source.Strategy{Tiers: []source.Source{first, second}}
	require.Equal(t, flow.LaneLive, s.Sample(context.Background(), target()).State)
	require.Zero(t, second.samples)

	for _, tc := range []struct {
		name string
		set  func()
	}{
		{"failed", func() { first.down, first.none = true, false }},
		{"nothing to tell", func() { first.down, first.none = false, true }},
	} {
		tc.set()
		before := second.samples

		got := s.Sample(context.Background(), target())

		assert.Equal(t, flow.LaneLive, got.State, tc.name)
		assert.Equal(t, before+1, second.samples, tc.name)
	}

	first.down, first.none = false, false
	asked := first.samples
	s.Sample(context.Background(), target())
	assert.Equal(t, asked+1, first.samples, "the chosen tier is still asked first")
}

func TestStrategyTellsTheStandInsFailureWhenTheChosenTierHasNothing(t *testing.T) {
	first := &tier{basis: flow.BasisRequests, ok: true, none: true}
	second := &tier{basis: flow.BasisRequests, ok: true, down: true}
	s := &source.Strategy{Tiers: []source.Source{first, second}}

	got := s.Sample(context.Background(), target())

	assert.Equal(t, flow.LaneFailed, got.State, "no data would hide why there is none")
	assert.Equal(t, "tier down", got.Reason)
}
