// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The contexts view builds a fleet out of the marked contexts, and @* widens it
// to every context.
func TestContextsViewMakesFleet(t *testing.T) {
	t.Parallel()

	h := e2e.Start(t, e2e.Options{Clusters: 3, Args: []string{"--context", "alpha"}, Seed: seedWorkloads})
	h.WaitFor("web-alpha-3")
	require.NotContains(t, h.Screen(), "Fleet:")

	h.Type(":ctx\n")
	s := h.WaitFor("HEALTH")
	for _, n := range []string{"alpha", "bravo", "charlie"} {
		assert.Contains(t, s, n)
	}
	h.Press("Space", "Down", "Space") // alpha and bravo.
	h.Press("u")

	s = h.WaitFor("(2/2 ready)")
	assert.Contains(t, s, "Current: bravo", "the context under the cursor, being marked, becomes the current context")
	s = h.WaitFor("web-bravo-3")
	assert.Contains(t, s, "web-alpha-1")
	assert.NotContains(t, s, "charlie")

	h.Type(":pods @*\n")
	h.WaitFor("(3/3 ready)")
	s = h.WaitFor("web-charlie-3")
	assert.Contains(t, s, "web-alpha-1")
	assert.Contains(t, s, "web-bravo-1")
}

// seedDrift gives every cluster the same deployments but for one that runs
// another image and one that only the first cluster has.
func seedDrift(name string, c *fakecluster.Cluster) {
	seedWorkloads(name, c)
	img := "api:1"
	if name == "bravo" {
		img = "api:2"
	}
	c.Add(e2e.Deployment("default", "api", img), e2e.Deployment("default", "same", "same:1"))
	if name == "alpha" {
		c.Add(e2e.Deployment("default", "only-alpha", "x:1"))
	}
}

// The drift view lists drifted workloads first, and d diffs their templates.
func TestDrift(t *testing.T) {
	t.Parallel()

	h := startFleet(t, e2e.Options{Seed: seedDrift})

	h.Type(":drift\n")
	h.WaitFor("DRIFT")
	s := h.WaitFor("only-alpha")
	rows := regexp.MustCompile(`(?m)^│ Deployment +(\S+)`).FindAllStringSubmatch(s, -1)
	var names []string
	for _, r := range rows {
		names = append(names, r[1])
	}
	// web-* deployments differ by name across clusters, so they are drifted too.
	require.GreaterOrEqual(t, len(names), 3)
	assert.Equal(t, "same", names[len(names)-1], "what does not drift comes last: %v", names)
	assert.Contains(t, names[:len(names)-1], "api")
	assert.Contains(t, names[:len(names)-1], "only-alpha")

	// Open the diff of api, which is not necessarily the second row.
	h.Type("/api\n")
	h.WaitGone("only-alpha")
	h.Press("d")
	s = h.WaitFor("+++ bravo")
	assert.Contains(t, s, "--- alpha")
	assert.Contains(t, s, "-  - image: api:1")
	assert.Contains(t, s, "+  - image: api:2")
}

const readOnlyBravo = `k9s:
  cluster: bravo
  readOnly: true
`

// A context can be read-only on its own: a delete is refused on its rows, before
// any dialog, and goes through on the others'.
func TestPerContextReadOnly(t *testing.T) {
	t.Parallel()

	h := startFleet(t, e2e.Options{Files: map[string]string{"clusters/bravo/bravo/config.yaml": readOnlyBravo}})

	filterTo(h, "web-bravo-1", 1)
	h.Press("Ctrl-D")
	h.WaitFlash("delete refused", "bravo", "is read-only")
	h.Never("a delete dialog was offered", func() bool {
		return strings.Contains(h.Screen(), "Delete pods")
	}, time.Second)
	h.Never("a delete reached the read-only cluster", func() bool {
		return len(h.Lab.Writes(t, "bravo", "DELETE", "/")) > 0
	}, 2*time.Second)

	h.Press("Esc")
	h.WaitFor("web-alpha-1")
	filterTo(h, "web-charlie-1", 1)
	h.Press("Ctrl-D")
	h.WaitFor("Delete pods default/web-charlie-1@charlie?")
	h.Press("Tab", "Enter")
	h.Eventually("the pod to be deleted on charlie", func() bool {
		return len(h.Lab.Writes(t, "charlie", "DELETE", podsPath)) == 1
	})
	assert.Empty(t, h.Lab.Writes(t, "bravo", "DELETE", "/"))
}
