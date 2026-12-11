// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package source reads what a cluster says about the traffic of a service and
// turns it into a flow.Sample. A source only ever talks to the cluster of the
// Target it is given: it holds no knowledge of the others.
package source

import (
	"context"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/flow"
)

// Querier runs the queries of one cluster's metrics source. It is implemented
// by client.MetricsServer.
type Querier interface {
	// QueryBatch runs the queries together, one answer for each, in order.
	QueryBatch(ctx context.Context, o client.Batch, qq ...string) ([]client.Answer, error)
}

// Target is what a source is asked about: one service on one cluster.
type Target struct {
	Cluster flow.ClusterRef
	Service flow.ServiceRef
	// Matchers are the extra label matchers of the cluster's metrics source,
	// without braces. They are blank if it has none.
	Matchers string
	// MeshIDUnique is true if no other cluster of the fleet reports the mesh ID
	// of the cluster, which is then enough to pick its series out of a metrics
	// source that holds several clusters.
	MeshIDUnique bool
	// HasProm is true if the cluster's metrics source can run queries.
	HasProm bool
	// StaleAfter is how long the source serves its last good answer when it
	// fails or is slow. Past it, nothing it said holds.
	StaleAfter time.Duration
}

// Source measures the traffic of a service from one kind of data.
type Source interface {
	// Basis says what the numbers of the source mean.
	Basis() flow.Basis
	// Probe tells whether the source can speak for the target. (true, "")
	// means it can, (false, why) that it definitely can not, and an error that
	// it could not be told. A source that is not there to be asked, or can not
	// be reached, says it with an *Unreachable: the strategy names it in the
	// reason of the lane.
	Probe(ctx context.Context, t Target) (ok bool, why string, err error)
	// Sample reads the target. It never fails silently: what could not be read
	// is the state and the reason of the sample.
	Sample(ctx context.Context, t Target) flow.Sample
}

// slow is the reason of a sample that is still being answered.
const slow = "slow: prometheus is still answering"

// reasonOf words an error of the metrics source for a lane.
func reasonOf(err error) string {
	msg := flow.Reason(err)
	// A phrase of GMP names its source already.
	if msg != "" && !strings.HasPrefix(msg, "prometheus") && !strings.HasPrefix(msg, "GMP:") {
		msg = "prometheus: " + msg
	}

	return msg
}

// Unreachable is what a probe returns when its source can not be asked at all:
// it is not set up, or what was tried to find it did not lead to one. Tried is
// one short phrase naming the source and why it is not there, which a strategy
// joins with those of the other sources into the reason of the lane. A source
// that is added later gives its own.
type Unreachable struct {
	// Tried says what was tried and what came of it, e.g. "k9s.metrics: none bound".
	Tried string
	// Err is set when something went wrong, as opposed to there being nothing
	// to try: the lane then fails instead of having no data.
	Err error
}

// Error implements error.
func (u *Unreachable) Error() string { return u.Tried }

// Unwrap implements the interface errors uses.
func (u *Unreachable) Unwrap() error { return u.Err }

// unreachableReason is the reason of a lane that no source can speak for.
func unreachableReason(tried []string) string {
	return "no Prometheus reachable for this cluster (tried: " + strings.Join(tried, "; ") + ")"
}

// noData is the sample of a cluster that has nothing to tell of the service.
func noData(t *Target, b flow.Basis, source, why string) flow.Sample {
	return flow.Sample{Cluster: t.Cluster, Basis: b, State: flow.LaneNoData, Reason: why, Source: source}
}

// failed is the sample of a cluster whose source could not be read: it is not
// the same as having nothing to say.
func failed(t *Target, b flow.Basis, source string, err error) flow.Sample {
	return flow.Sample{Cluster: t.Cluster, Basis: b, State: flow.LaneFailed, Reason: reasonOf(err), Source: source}
}

// pending is the sample of a source that has not answered yet: whoever holds a
// good one may keep showing it.
func pending(t *Target, b flow.Basis, source string) flow.Sample {
	return flow.Sample{Cluster: t.Cluster, Basis: b, State: flow.LanePending, Reason: slow, Source: source}
}
