// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"testing"
	"time"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The mesh view has a row per cluster, with what each is to Istio.
func TestMeshView(t *testing.T) {
	t.Parallel()

	h := startFleet(t, e2e.Options{Seed: seedMesh})
	allReady(h)

	h.Type(":mesh\n")
	s := h.WaitFor("mesh(all)[3]")
	for _, c := range []string{"alpha", "bravo", "charlie"} {
		assert.Contains(t, s, "net-"+c)
	}
	assert.Contains(t, s, "EW")
	assert.Contains(t, s, "1.22.3 (default)")
	h.Golden("mesh_200x50")
}

// The traffic view tells where traffic to a service can go, flags what is
// wrong with it, and diffs the rules of the clusters.
func TestTrafficView(t *testing.T) {
	t.Parallel()

	h := startFleet(t, e2e.Options{Seed: seedMesh})
	allReady(h)

	h.Type(":traffic shop\n")
	s := h.WaitFor("traffic(shop)[2/3]")
	assert.Contains(t, s, "single-cluster")
	assert.Contains(t, s, "no-endpoints")
	assert.Contains(t, s, "dr-drift")
	assert.Contains(t, s, "3/3|2/3|0/1")
	h.Golden("traffic_200x50")

	// Flagged only hides the service nothing is wrong with, and brings it back.
	h.WaitFor("cache")
	h.Press("t")
	s = h.WaitGone("cache")
	assert.Contains(t, s, "web")
	h.Press("t")
	h.WaitFor("cache")

	h.Type("/web\n")
	h.WaitGone("single-cluster")
	h.Press("d")
	s = h.WaitFor("+++ bravo")
	assert.Contains(t, s, "--- alpha")
}

// 80x24 is the smallest screen: the fleet still reads, and nothing but the
// last column is cut.
func TestFleetLook80x24(t *testing.T) {
	t.Parallel()

	h := e2e.Start(t, e2e.Options{
		Clusters: 3, Args: []string{"--contexts", e2e.ContextList(3)},
		Cols: 80, Rows: 24, Seed: seedWorkloads,
	})

	h.WaitFor("(3/3 ready)", time.Minute)
	s := h.WaitFor("web-charlie-3")
	require.Contains(t, s, "CLUSTER")
	h.Golden("fleet_80x24")
}
