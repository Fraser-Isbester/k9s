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
