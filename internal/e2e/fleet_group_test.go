// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// scaled returns the deployment api of a cluster, of replicas replicas of which
// ready are.
func scaled(name string, replicas, ready int64) *unstructured.Unstructured {
	d := e2e.Deployment("default", name, "api:1")
	_ = unstructured.SetNestedField(d.Object, replicas, "spec", "replicas")
	_ = unstructured.SetNestedField(d.Object, replicas, "status", "replicas")
	_ = unstructured.SetNestedField(d.Object, ready, "status", "readyReplicas")
	_ = unstructured.SetNestedField(d.Object, ready, "status", "availableReplicas")
	_ = unstructured.SetNestedField(d.Object, ready, "status", "updatedReplicas")

	return d
}

// seedGroups gives every cluster the deployment api, in different shapes, and
// two of them cache, besides a deployment of their own each.
func seedGroups(name string, c *fakecluster.Cluster) {
	seedWorkloads(name, c)
	switch name {
	case "alpha":
		c.Add(scaled("api", 3, 3), scaled("cache", 1, 1))
	case "bravo":
		c.Add(scaled("api", 3, 2), scaled("cache", 2, 2))
	default:
		c.Add(scaled("api", 2, 2))
	}
}

// groupedDeploys starts a fleet at the size and opens its deployments, grouped.
func groupedDeploys(t *testing.T, cols, rows int) *e2e.Harness {
	t.Helper()

	h := startFleet(t, e2e.Options{Seed: seedGroups, Cols: cols, Rows: rows})
	h.Type(":deploy\n")
	h.WaitFor("CLUSTERS")
	h.WaitFor("web-charlie-1")
	h.WaitFor("⎈3/3")

	return h
}

// A deployment that lives on several clusters is one row, that tells which and
// how each fares.
func TestGroupedDeploymentsLook(t *testing.T) {
	for _, sz := range []struct {
		name       string
		cols, rows int
	}{{"group_deploy_200x50", 200, 50}, {"group_deploy_80x24", 80, 24}} {
		t.Run(sz.name, func(t *testing.T) {
			h := groupedDeploys(t, sz.cols, sz.rows)

			s := h.Screen()
			assert.NotContains(t, s, "\x1e", "the group separator leaked onto the screen")
			assert.NotContains(t, s, "│ CLUSTER ", "no column of a cluster each")
			h.Golden(sz.name)
		})
	}
}

// The clusters of a grouped row are a count; wide mode names them.
func TestGroupedDeploymentsNameTheClustersWhenWide(t *testing.T) {
	h := groupedDeploys(t, 200, 50)

	s := h.Screen()
	assert.NotContains(t, s, "CLUSTER-NAMES")
	assert.NotContains(t, s, "alpha|bravo")

	h.Press("Ctrl-W")
	s = h.WaitFor("CLUSTER-NAMES")
	assert.Contains(t, s, "BY-CLUSTER")
	assert.Contains(t, s, "alpha|bravo|charlie")
	assert.Contains(t, s, "alpha(3/3)|bravo(2/3)|charlie(2/2)")
}

// Shift-G brings back a row per cluster, and again a row per object.
func TestShiftGTogglesTheRows(t *testing.T) {
	h := groupedDeploys(t, 200, 50)

	h.Press("Shift-G")
	s := h.WaitUntil("a row per cluster", func(s string) bool {
		return strings.Contains(s, "CLUSTER ") && strings.Count(s, " alpha ") >= 3
	})
	assert.NotContains(t, s, "CLUSTERS")
	h.WaitFor("Rows are shown per cluster")

	h.Press("Shift-G")
	h.WaitUntil("a row per object", func(s string) bool {
		return strings.Contains(s, "CLUSTERS") && strings.Count(s, " api ") == 1
	})
}

// `:fleet mode off` shows a row per cluster, and is kept for the next time.
func TestFleetModeOffRestoresTheRows(t *testing.T) {
	h := groupedDeploys(t, 200, 50)

	h.Type(":fleet mode off\n")
	h.WaitFor("Rows are shown per cluster")
	h.WaitUntil("a row per cluster", func(s string) bool {
		return strings.Contains(s, "CLUSTER ") && strings.Count(s, " alpha ") >= 3
	})
	cfg, err := os.ReadFile(filepath.Join(h.Dir, "config", "config.yaml"))
	require.NoError(t, err)
	assert.Contains(t, string(cfg), "grouped: false")

	// Other views are as they were, and a view opened now is per cluster too.
	h.Type(":svc\n")
	h.WaitFor("services(default)")
	h.Type(":deploy\n")
	h.WaitFor("web-charlie-1")
	s := h.Screen()
	assert.NotContains(t, s, "CLUSTERS")

	h.Type(":fleet mode on\n")
	h.WaitFor("Rows are grouped across clusters")
	h.WaitFor("CLUSTERS")
}

// A row that stands for several clusters is read only for now: whatever is
// asked of it is refused in a few words, and nothing reaches a cluster.
func TestGroupRowIsRefused(t *testing.T) {
	h := groupedDeploys(t, 200, 50)
	filterTo(h, "api", 1)

	const msg = "deployment default/api is on 3 clusters: press Shift-G for per-cluster rows"
	for _, key := range []string{"Enter", "d", "y", "e", "l", "Shift-F", "s", "r", "Ctrl-D", "Shift-J", "z"} {
		t.Run(key, func(t *testing.T) {
			h.Press(key)
			h.WaitFor(msg, 10*time.Second)
			s := h.Screen()
			assert.NotContains(t, s, "Confirm", "no dialog offers what can't be done")
			assert.NotContains(t, s, "\x1e")
			h.WaitGone(msg, 15*time.Second)
		})
	}
	h.Never("a cluster was written to", func() bool {
		for _, n := range h.Lab.Names() {
			for _, m := range []string{"POST", "PUT", "PATCH", "DELETE"} {
				for _, r := range h.Lab.Writes(t, n, m, "/") {
					// Asking what may be done is not doing it.
					if !strings.Contains(r.Path, "selfsubjectaccessreviews") {
						t.Logf("%s %s %s", n, m, r.Path)
						return true
					}
				}
			}
		}

		return false
	}, 2*time.Second)
}
