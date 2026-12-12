// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"testing"
	"time"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/stretchr/testify/assert"
)

// The stock single cluster screen has no CLUSTER column and no fleet header.
func TestSingleClusterLook(t *testing.T) {
	t.Parallel()

	h := e2e.Start(t, e2e.Options{Args: []string{"--context", "alpha"}, Seed: seedWorkloads})

	s := h.WaitFor("web-alpha-3")
	assert.NotContains(t, s, "CLUSTER")
	assert.NotContains(t, s, "Fleet:")
	h.Golden("single_200x50")
}

// A fleet adds the CLUSTER column, the fleet header and the title tally.
func TestFleetLook(t *testing.T) {
	t.Parallel()

	for _, sz := range []struct {
		name       string
		cols, rows int
	}{{"fleet_200x50", 200, 50}, {"fleet_120x35", 120, 35}} {
		t.Run(sz.name, func(t *testing.T) {
			h := e2e.Start(t, e2e.Options{
				Clusters: 3, Args: []string{"--contexts", e2e.ContextList(3)},
				Cols: sz.cols, Rows: sz.rows, Seed: seedWorkloads,
			})

			h.WaitFor("(3/3 ready)", 10*time.Second)
			h.WaitFor("web-charlie-3")
			// The clusters fill the table in as they answer.
			s := h.WaitFor("live · 3/3")
			assert.Contains(t, s, "CLUSTER")
			assert.Contains(t, s, "Fleet:")
			h.Golden(sz.name)
		})
	}
}
