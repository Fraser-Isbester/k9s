// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package watch

import (
	"strconv"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/stretchr/testify/assert"
)

func TestRBACCacheLetsGoOfExpiredDecisions(t *testing.T) {
	c := newRBACCache(time.Second)
	now := time.Now()
	c.now = func() time.Time { return now }
	for i := range rbacPruneAt {
		c.set(makeRBACKey("default", client.PodGVR, "pod-"+strconv.Itoa(i), client.GetAccess), true)
	}
	assert.Len(t, c.entries, rbacPruneAt)

	now = now.Add(2 * time.Second)
	k := makeRBACKey("default", client.PodGVR, "fresh", client.GetAccess)
	c.set(k, true)
	assert.Len(t, c.entries, 1, "the expired decisions are gone")
	allowed, ok := c.get(k)
	assert.True(t, allowed && ok)
}
