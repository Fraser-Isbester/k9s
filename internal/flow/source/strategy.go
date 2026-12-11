// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source

import (
	"cmp"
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
	// answered is set when a tier was asked and holds no series of the
	// service, as against there being none to ask: see flow.Sample.NoSeries.
	answered bool
	at       time.Time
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
		if c.tier < 0 {
			smp := noData(&t, flow.BasisNone, "", c.why)
			smp.NoSeries = c.answered

			return smp
		}

		return s.Tiers[c.tier].Sample(ctx, t)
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
		if smp.State != flow.LaneNoData {
			return smp
		}
	}

	var (
		why   []string
		tried []string
		cause error
	)
	for i, tier := range s.Tiers {
		ok, w, err := tier.Probe(ctx, t)
		var un *Unreachable
		if errors.As(err, &un) {
			// Not there to be asked: the next tier may be, and what was tried
			// here is told in the end if none is.
			tried = append(tried, un.Tried)
			cause = cmp.Or(cause, un.Err)
			continue
		}
		if err != nil {
			// Not remembered: the next sample asks again. A source that is
			// still answering is pending, one that failed has failed: neither
			// is a service the mesh does not carry.
			if errors.Is(err, client.ErrMetricsPending) {
				return pending(&t, tier.Basis(), "")
			}

			if c, had := s.prior(k); had && c.tier == i {
				return tier.Sample(ctx, t)
			}

			return failed(&t, tier.Basis(), "", err)
		}
		if ok {
			s.remember(k, choice{tier: i})

			return tier.Sample(ctx, t)
		}
		why = append(why, w)
	}

	if len(tried) > 0 && len(why) == 0 {
		// No tier is there to be asked: that is the reason, and what was
		// tried says why. A tier that was asked and had nothing to tell has
		// a reason of its own, below, for the cluster does have a source.
		reason := unreachableReason(tried)
		if cause != nil {
			// Something went wrong where it was tried: not a cluster with
			// nothing to say. Not remembered, so that it is asked again.
			return flow.Sample{Cluster: t.Cluster, Basis: flow.BasisNone, State: flow.LaneFailed, Reason: reason}
		}
		s.remember(k, choice{tier: -1, why: reason})

		return noData(&t, flow.BasisNone, "", reason)
	}

	// A tier that was probed and said it has no series did answer. Here, and
	// in a probe that is remembered, that is the only way to have one.
	reason := strings.Join(why, "; ")
	answered := len(why) > 0
	if reason == "" {
		reason = "no metrics source"
	}
	s.remember(k, choice{tier: -1, why: reason, answered: answered})

	smp := noData(&t, flow.BasisNone, "", reason)
	smp.NoSeries = answered

	return smp
}
