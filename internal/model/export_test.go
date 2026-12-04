// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"time"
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
