// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package source reads what a cluster says about the traffic of a service and
// turns it into a flow.Sample. A source only ever talks to the cluster of the
// Target it is given: it holds no knowledge of the others.
package source

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/flow"
)

// Querier runs the queries of one cluster's metrics source. It is implemented
// by client.MetricsServer.
type Querier interface {
	// QueryAnswer runs an instant query, serving an answer no older than maxAge.
	QueryAnswer(ctx context.Context, q string, maxAge time.Duration) (client.Answer, error)
	// CheckSingleCluster refuses a source that holds the series of several
	// clusters, when nothing tells them apart.
	CheckSingleCluster(ctx context.Context) error
}

// Target is what a source is asked about: one service on one cluster.
type Target struct {
	Cluster flow.ClusterRef
	Service flow.ServiceRef
	// Matchers are the extra label matchers of the cluster's metrics source,
	// without braces. They are blank if it has none.
	Matchers string
	// HasProm is true if the cluster's metrics source can run queries.
	HasProm bool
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

// maxReason bounds a reason, which is shown on one line of a lane.
const maxReason = 80

// reasonOf words an error for a lane: the most specific message of its chain,
// which says what failed without repeating how the call got there.
func reasonOf(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.DeadlineExceeded):
		return "prometheus: timeout"
	case errors.Is(err, context.Canceled):
		return "prometheus: canceled"
	}

	inner := err
	for u := errors.Unwrap(inner); u != nil; u = errors.Unwrap(inner) {
		inner = u
	}
	msg := strings.Join(strings.Fields(inner.Error()), " ")
	if !strings.HasPrefix(msg, "prometheus") {
		msg = "prometheus: " + msg
	}
	if r := []rune(msg); len(r) > maxReason {
		msg = string(r[:maxReason-1]) + "…"
	}

	return msg
}

// noData is the sample of a cluster that has nothing to tell of the service.
func noData(t *Target, b flow.Basis, source, why string) flow.Sample {
	return flow.Sample{Cluster: t.Cluster, Basis: b, State: flow.LaneNoData, Reason: why, Source: source}
}
