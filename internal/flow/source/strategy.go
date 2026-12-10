// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/flow"
)

// DefaultProbeTTL is how long what a probe found holds.
const DefaultProbeTTL = time.Minute

// Strategy picks, per cluster and service, the first of its tiers that can
// speak, and samples with it.
//
// A tier is only given up on a successful negative probe: when the probe fails,
// the lane says so and nothing else is tried, or a cluster whose Prometheus is
// down would silently turn into a lane of another meaning. A tier that was
// chosen before is still sampled when its probe fails, for what it can still
// serve of its last readings is the tier's own to say, stale and for as long as
// it allows.
type Strategy struct {
	// Tiers are the sources, the preferred first.
	Tiers []Source
	// ProbeTTL is how long the outcome of probes holds, DefaultProbeTTL if not positive.
	ProbeTTL time.Duration
	// Now is the clock, time.Now if nil.
	Now func() time.Time

	mx     sync.Mutex
	chosen map[choiceKey]choice
}

type choiceKey struct {
	cluster string
	svc     flow.ServiceRef
}

// choice is the outcome of probing: the tier that can speak, or -1 and why none can.
type choice struct {
	tier int
	why  string
	at   time.Time
}

func (s *Strategy) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}

	return time.Now()
}

func (s *Strategy) ttl() time.Duration {
	if s.ProbeTTL > 0 {
		return s.ProbeTTL
	}

	return DefaultProbeTTL
}

func (s *Strategy) recall(k choiceKey) (choice, bool) {
	s.mx.Lock()
	defer s.mx.Unlock()

	c, ok := s.chosen[k]
	if !ok || s.now().Sub(c.at) >= s.ttl() {
		return choice{}, false
	}

	return c, true
}

// prior is the outcome of an earlier probe, however old.
func (s *Strategy) prior(k choiceKey) (choice, bool) {
	s.mx.Lock()
	defer s.mx.Unlock()

	c, ok := s.chosen[k]

	return c, ok
}

func (s *Strategy) remember(k choiceKey, c choice) {
	s.mx.Lock()
	defer s.mx.Unlock()

	if s.chosen == nil {
		s.chosen = make(map[choiceKey]choice)
	}
	c.at = s.now()
	s.chosen[k] = c
}

// Sample reads the target with the first tier that can speak for it.
func (s *Strategy) Sample(ctx context.Context, t Target) flow.Sample { //nolint:gocritic // a value is what the interface passes, and nothing changes it.
	k := choiceKey{t.Cluster.Name, t.Service}
	if c, ok := s.recall(k); ok {
		switch {
		case c.tier >= 0:
			return s.sampleOf(ctx, &t, c.tier)
		case !s.speaksNow(&t):
			return noData(&t, flow.BasisNone, "", c.why)
		}
		// A tier that could not speak when it was probed can now: the no that
		// was remembered is of a service that has changed since.
	}

	// The preferred tier, if it spoke before, is asked for its readings right
	// away: having them is being able to speak, and a probe first would be a
	// second round of queries to learn the same. Only when it has none is it
	// probed again, with the others.
	if c, had := s.prior(k); had && c.tier == 0 {
		smp := s.Tiers[0].Sample(ctx, t)
		if smp.State == flow.LaneLive {
			s.remember(k, c)
		}
		// With nothing to tell, or having failed with nothing left to show,
		// it is probed again with the others: one of them may speak.
		if smp.State != flow.LaneNoData && smp.State != flow.LaneFailed {
			return smp
		}
	}

	var why []string
	for i, tier := range s.Tiers {
		ok, w, err := tier.Probe(ctx, t)
		if err != nil {
			// Not remembered: the next sample asks again. A source that is
			// still answering is pending, one that failed has failed: neither
			// is a service the mesh does not carry.
			var pe *PendingError
			switch {
			case errors.As(err, &pe):
				return pending(&t, tier.Basis(), "", pe.Why)
			case errors.Is(err, client.ErrMetricsPending):
				return pending(&t, tier.Basis(), "", "")
			}

			// A tier further down that measures the same thing speaks in its
			// place: the lane keeps its meaning, and says where its figures
			// are from. It is not remembered, so one failed read does not
			// cost the preferred tier its place: the next sample asks it
			// first again. A stand-in that fails too says nothing the
			// preferred tier's own failure does not.
			if smp, found := s.standIn(ctx, &t, i); found && smp.State != flow.LaneFailed && smp.State != flow.LaneNoData {
				return smp
			}
			if c, had := s.prior(k); had && c.tier == i {
				return tier.Sample(ctx, t)
			}

			return failed(&t, tier.Basis(), "", err)
		}
		if ok {
			s.remember(k, choice{tier: i})

			return s.sampleOf(ctx, &t, i)
		}
		why = append(why, w)
	}

	reason := strings.Join(why, "; ")
	if reason == "" {
		reason = "no metrics source"
	}
	s.remember(k, choice{tier: -1, why: reason})

	return noData(&t, flow.BasisNone, "", reason)
}

// speaker is a tier that can tell, at no cost, whether it could speak for a
// target as it is now.
type speaker interface {
	CanSpeakNow(t *Target) bool
}

// speaksNow tells that a tier which knows at no cost says it could speak.
func (s *Strategy) speaksNow(t *Target) bool {
	for _, tier := range s.Tiers {
		if sp, ok := tier.(speaker); ok && sp.CanSpeakNow(t) {
			return true
		}
	}

	return false
}

// sampleOf reads the target with the tier chosen for it. When that tier fails
// or has nothing to tell, a tier further down that measures the same speaks
// in its place: the lane keeps its meaning, and says where its figures are
// from. The choice stands, so the next sample asks the chosen tier first.
func (s *Strategy) sampleOf(ctx context.Context, t *Target, i int) flow.Sample {
	smp := s.Tiers[i].Sample(ctx, *t)
	if smp.State != flow.LaneFailed && smp.State != flow.LaneNoData {
		return smp
	}
	alt, found := s.standIn(ctx, t, i)
	switch {
	case !found:
		return smp
	case alt.State == flow.LaneFailed && smp.State == flow.LaneFailed:
		// Both failed: the failure of the one chosen is the one to mend.
		return smp
	case alt.State == flow.LaneNoData:
		return smp
	}

	// A stand-in that failed where the chosen tier had nothing is told: no
	// data would hide what keeps the lane from having any.
	return alt
}

// standIn is the sample of the first tier after the one that could not speak
// that measures the same thing and can speak for the target. A tier of
// another basis is never one: a cluster whose source is down must not turn
// into a lane of another meaning.
func (s *Strategy) standIn(ctx context.Context, t *Target, failed int) (flow.Sample, bool) {
	for j := failed + 1; j < len(s.Tiers); j++ {
		if s.Tiers[j].Basis() != s.Tiers[failed].Basis() {
			continue
		}
		if ok, _, err := s.Tiers[j].Probe(ctx, *t); err != nil || !ok {
			continue
		}

		return s.Tiers[j].Sample(ctx, *t), true
	}

	return flow.Sample{}, false
}
