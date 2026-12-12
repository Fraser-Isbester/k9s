// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/stretchr/testify/assert"
)

// The first paint of a fleet table shows the clusters that answered, the title
// counts the others as pending, and they fill in when they answer.
func TestProgressiveFirstPaint(t *testing.T) {
	t.Parallel()

	h := startFleet(t, e2e.Options{})
	allReady(h)

	// Deployments were not listed yet: charlie has to be asked.
	h.Cluster("charlie").SetLatency(3 * time.Second)
	h.Type(":deploy\n")

	// The pods it leaves have the same names, and the title and the rows of
	// a frame may be caught apart.
	s := h.WaitUntil("the clusters that answered", func(s string) bool {
		for _, want := range []string{"deployments(", "syncing 2/3…", "web-alpha-1", "web-bravo-1"} {
			if !strings.Contains(s, want) {
				return false
			}
		}

		return true
	}, 2*time.Second)
	assert.NotContains(t, s, "web-charlie-1", "charlie has not answered")
	assert.NotContains(t, s, "No resources found")

	s = h.WaitFor("web-charlie-1", 15*time.Second)
	assert.NotContains(t, s, "…")
	h.WaitFor("live · 3/3")
}
