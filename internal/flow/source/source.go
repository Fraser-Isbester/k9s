// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package source reads what a cluster says about the traffic of a service and
// turns it into a flow.Sample. A source only ever talks to the cluster of the
// Target it is given: it holds no knowledge of the others.
package source

import (
	"context"
	"errors"
	"fmt"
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
	// Pods are the pods of the service on the cluster, as its caches know them.
	// They are only meaningful if PodsKnown.
	Pods []flow.PodInfo
	// PodsKnown is false while the caches that tell the pods are not synced:
	// no pods then is not a service without pods.
	PodsKnown bool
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
	// it could not be told.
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
	if msg != "" && !strings.HasPrefix(msg, "prometheus") {
		msg = "prometheus: " + msg
	}

	return msg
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

// PendingError is what a probe returns when it can not tell yet, and why: the
// lane is pending with Why, and nothing else is tried.
type PendingError struct{ Why string }

// Error implements error.
func (e *PendingError) Error() string { return e.Why }

// pending is the sample of a source that has not answered yet: whoever holds a
// good one may keep showing it.
func pending(t *Target, b flow.Basis, source, why string) flow.Sample {
	if why == "" {
		why = slow
	}

	return flow.Sample{Cluster: t.Cluster, Basis: b, State: flow.LanePending, Reason: why, Source: source}
}

// Unreachable is a Source for a cluster with no reachable Prometheus: it fails
// fast with what was tried and why, rather than reporting no data.
type Unreachable struct {
	Tried string
	Err   error
}

// Basis implements Source.
func (*Unreachable) Basis() flow.Basis { return flow.BasisRequests }

// Probe implements Source.
func (u *Unreachable) Probe(_ context.Context, _ Target) (bool, string, error) { //nolint:gocritic // interface value
	return false, "", u.err()
}

// Sample implements Source.
func (u *Unreachable) Sample(_ context.Context, t Target) flow.Sample { //nolint:gocritic // interface value
	return failed(&t, flow.BasisRequests, "", u.err())
}

func (u *Unreachable) err() error {
	switch {
	case u.Tried != "" && u.Err != nil:
		return fmt.Errorf("no reachable prometheus (tried %s): %w", u.Tried, u.Err)
	case u.Tried != "":
		return fmt.Errorf("no reachable prometheus (tried %s)", u.Tried)
	case u.Err != nil:
		return fmt.Errorf("no reachable prometheus: %w", u.Err)
	default:
		return errors.New("no reachable prometheus")
	}
}
