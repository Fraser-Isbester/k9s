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
		// What charlie's api selects is not what the others' do.
		api := scaled("api", 2, 2)
		_ = unstructured.SetNestedStringMap(api.Object, map[string]string{"app": "api-charlie"}, "spec", "selector", "matchLabels")
		c.Add(api)
	}
	selector := "api"
	if name == "charlie" {
		selector = "api-charlie"
	}
	c.Add(labeled(e2e.RunningPod("default", "x-api-"+name+"-1"), selector), apiService(selector))
	if name == "alpha" {
		// Only what charlie's selector picks, which is not alpha's to show.
		c.Add(labeled(e2e.RunningPod("default", "x-decoy-alpha"), "api-charlie"))
	}
}

// labeled gives a pod the label app.
func labeled(p *unstructured.Unstructured, app string) *unstructured.Unstructured {
	p.SetLabels(map[string]string{"app": app})

	return p
}

// apiService returns the service api, that selects the pods labeled app.
func apiService(app string) *unstructured.Unstructured {
	svc := fakecluster.NewObject("v1", "Service", "default", "api")
	_ = unstructured.SetNestedStringMap(svc.Object, map[string]string{"app": app}, "spec", "selector")
	_ = unstructured.SetNestedField(svc.Object, "ClusterIP", "spec", "type")

	return svc
}

// groupedDeploys starts a fleet at the size and opens its deployments, grouped.
func groupedDeploys(t *testing.T, cols, rows int) *e2e.Harness {
	t.Helper()

	h := startFleet(t, e2e.Options{Seed: seedGroups, Cols: cols, Rows: rows})
	h.Type(":deploy\n")
	h.WaitFor("CLUSTERS")
	h.WaitFor("web-charlie-1")
	h.WaitFor("live · 3/3")

	return h
}

// A deployment that lives on several clusters is one row, that tells which and
// how each fares.
func TestGroupedDeploymentsLook(t *testing.T) {
	t.Parallel()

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
	t.Parallel()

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
	t.Parallel()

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
	t.Parallel()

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

// What a row that stands for several clusters is asked to change is refused in
// a few words, naming it, and nothing reaches a cluster.
func TestGroupRowIsRefused(t *testing.T) {
	t.Parallel()

	h := groupedDeploys(t, 200, 50)
	filterTo(h, "api", 1)

	for key, action := range map[string]string{
		"e": "Edit", "s": "Scale", "r": "Restart", "Ctrl-D": "Delete", "Shift-F": "Port-Forward", "i": "Set Image",
	} {
		t.Run(key, func(t *testing.T) {
			msg := action + " acts on one cluster: Shift-G shows a row per cluster"
			h.Press(key)
			h.WaitFor(msg, 10*time.Second)
			s := h.Screen()
			assert.NotContains(t, s, "Confirm", "no dialog offers what can't be done")
			assert.NotContains(t, s, "is on 3 clusters")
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

// Enter on a deployment of several clusters lists the pods it selects on all of
// them, each by what its own deployment selects.
func TestEnterOnAGroupedDeploymentShowsThePodsOfEveryCluster(t *testing.T) {
	t.Parallel()

	h := groupedDeploys(t, 200, 50)
	filterTo(h, "api", 1)

	h.Press("Enter")
	h.WaitFor("api-charlie-1")
	h.WaitFor("api-alpha-1")
	h.WaitFor("api-bravo-1")
	s := h.Screen()
	assert.NotContains(t, s, "decoy-alpha", "alpha's own selector picks pods, not charlie's")
	assert.NotContains(t, s, "web-alpha-1", "only what the deployments select")
	assert.NotContains(t, s, "\x1e")
}

func TestEnterOnAGroupedServiceShowsThePodsOfEveryCluster(t *testing.T) {
	t.Parallel()

	h := groupedDeploys(t, 200, 50)
	h.Type(":svc\n")
	h.WaitFor("CLUSTERS")
	filterTo(h, "api", 1)

	h.Press("Enter")
	h.WaitFor("api-charlie-1")
	h.WaitFor("api-alpha-1")
	s := h.WaitFor("api-bravo-1")
	assert.NotContains(t, s, "decoy-alpha")
}

// A namespace is one row, whichever the clusters that have it.
func TestNamespacesAreOneRowEach(t *testing.T) {
	t.Parallel()

	h := groupedDeploys(t, 200, 50)
	h.Type(":ns\n")
	h.WaitFor("kube-system")
	s := h.WaitUntil("a row per namespace", func(s string) bool {
		return strings.Contains(s, "CLUSTERS")
	})
	assert.Equal(t, 1, strings.Count(s, "kube-system"), "not a row per cluster:\n%s", s)
	assert.NotContains(t, s, "\x1e")

	// Using one is the fleet's namespace.
	filterTo(h, "kube-system", 1)
	h.Press("Enter")
	h.WaitFor("dns-alpha-1")
	h.WaitFor("dns-bravo-1")
	h.WaitFor("dns-charlie-1")
}

// Describe opens the first cluster that has the object, and steps to the others.
func TestDescribeStepsThroughTheClusters(t *testing.T) {
	t.Parallel()

	h := groupedDeploys(t, 200, 50)
	filterTo(h, "api", 1)

	h.Press("d")
	h.WaitFor("Describe(default/api @alpha · 1/3)")
	h.Press("tab")
	h.WaitFor("Describe(default/api @bravo · 2/3)")
	h.Press("tab")
	h.WaitFor("Describe(default/api @charlie · 3/3)")
	h.Press("tab")
	h.WaitFor("@alpha · 1/3")
	h.Press("backtab")
	h.WaitFor("@charlie · 3/3")
	h.Press("Esc")
	h.WaitFor("CLUSTERS")

	h.Press("y")
	h.WaitFor("YAML(default/api @alpha · 1/3)")
	h.Press("tab")
	h.WaitFor("YAML(default/api @bravo · 2/3)")
	h.Press("Esc")
	h.Never("a cluster was written to", func() bool {
		for _, n := range h.Lab.Names() {
			if len(h.Lab.Writes(t, n, "DELETE", "/")) > 0 {
				return true
			}
		}

		return false
	}, time.Second)
}
