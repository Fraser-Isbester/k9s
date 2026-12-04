// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"time"

	"github.com/derailed/k9s/internal/fleet"
)

// SetRetryBound overrides the backoff give-up bound for tests.
func (t *Table) SetRetryBound(d time.Duration) {
	t.retryBound = d
}

// RunUpdater runs the table updater loop synchronously for tests.
func (t *Table) RunUpdater(ctx context.Context) {
	t.updater(ctx)
}

// SetFanoutTimings overrides the per cluster deadline and the staleness bound
// of merged tables for tests.
func (t *Table) SetFanoutTimings(timeout, ttl time.Duration) {
	t.fanoutTimeout, t.staleTTL = timeout, ttl
}

// Subscriptions returns how many informers the table is woken by.
func (t *Table) Subscriptions() int {
	return int(t.nsubs.Load())
}

// FansOut tells if the table would be merged across the fleet in ctx.
func (t *Table) FansOut(ctx context.Context) bool {
	return t.fanoutSessions(ctx) != nil
}

// Fetches returns how many times the feed of a cluster listed the resource,
// and whether the table has such a feed.
func (t *Table) Fetches(cluster string) (n uint64, ok bool) {
	t.fan.mx.Lock()
	defer t.fan.mx.Unlock()

	f, ok := t.fan.feeds[fleet.ClusterName(cluster)]
	if !ok {
		return 0, false
	}

	return f.seq.Load(), true
}

// ListAgain asks every feed to list as it does when its refresh rate is up.
func (t *Table) ListAgain() {
	t.fan.mx.Lock()
	defer t.fan.mx.Unlock()

	for _, f := range t.fan.feeds {
		f.nudge()
	}
}

// Feeds returns how many clusters the table has a feed for.
func (t *Table) Feeds() int {
	t.fan.mx.Lock()
	defer t.fan.mx.Unlock()

	return len(t.fan.feeds)
}
