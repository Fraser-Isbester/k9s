// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio

import (
	"testing"
	"time"
)

// SetNoIDFor sets how long an identity without a cluster ID is kept, for the test.
func SetNoIDFor(t *testing.T, d time.Duration) {
	t.Helper()

	was := noIDFor
	noIDFor = d
	t.Cleanup(func() { noIDFor = was })
}
