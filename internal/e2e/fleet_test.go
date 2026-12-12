// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var podGVR = schema.GroupVersionResource{Version: "v1", Resource: "pods"}

const podsPath = "/api/v1/namespaces/default/pods/"

// fleetSize is the number of clusters of a fleet in these tests.
const fleetSize = 3

// startupReady bounds how long the header takes to count the clusters of a
// fleet ready at startup: well below the 15 seconds between health checks, so
// that waiting for the next check does not pass.
const startupReady = 10 * time.Second

// startFleet starts k9s on a fleet of fleetSize clusters and waits for the pods
// of seedWorkloads and for the header to count every cluster ready.
func startFleet(t *testing.T, opts e2e.Options) *e2e.Harness { //nolint:gocritic // options are a value type by design.
	t.Helper()

	opts.Clusters = fleetSize
	opts.Args = append([]string{"--contexts", e2e.ContextList(fleetSize)}, opts.Args...)
	if opts.Seed == nil {
		opts.Seed = seedWorkloads
	}
	h := e2e.Start(t, opts)
	h.WaitFor(fmt.Sprintf("web-%s-3", e2e.SpecsFor(fleetSize)[fleetSize-1].Name))
	allReady(h, startupReady)

	return h
}

// allReady waits for the header to count all the clusters ready.
func allReady(h *e2e.Harness, timeout ...time.Duration) {
	h.WaitFor(fmt.Sprintf("(%d/%d ready)", fleetSize, fleetSize), append(timeout, time.Minute)[0])
}

// filterTo narrows the table to the rows matching text, so that the cursor,
// which starts on the first row, is on the row the test means.
func filterTo(h *e2e.Harness, text string, rows int) {
	h.Type("/" + text + "\n")
	h.WaitFor(fmt.Sprintf("[%d]", rows))
}

// Describe and YAML on a row of another cluster show that cluster's object.
func TestDescribeAndYAMLOnOtherCluster(t *testing.T) {
	t.Parallel()

	h := startFleet(t, e2e.Options{})
	// The same pod everywhere, told apart by an annotation each cluster sets.
	h.Lab.Each(func(name string, c *fakecluster.Cluster) {
		p := e2e.RunningPod("default", "shared")
		p.SetAnnotations(map[string]string{"home": "on-" + name})
		c.Add(p)
	})
	h.WaitFor("shared")
	filterTo(h, "shared", 3)
	h.Press("Down") // alpha, bravo, charlie: bravo.

	for _, key := range []string{"d", "y"} {
		h.Press(key)
		s := h.WaitFor("on-bravo")
		assert.NotContains(t, s, "on-alpha")
		assert.NotContains(t, s, "on-charlie")
		assert.NotContains(t, s, "\x1f", "the cluster separator leaked onto the screen")
		h.Press("Esc")
		h.WaitFor("CLUSTER")
	}
}

// Deleting a pod of a cluster that isn't the current context deletes it there, once,
// and nowhere else.
func TestDeleteOnOtherCluster(t *testing.T) {
	t.Parallel()

	h := startFleet(t, e2e.Options{})
	filterTo(h, "web-bravo-2", 1)

	h.Press("Ctrl-D")
	h.WaitFor("Delete pods default/web-bravo-2@bravo?")
	h.Press("Tab", "Enter") // From the first field to OK.

	h.Eventually("the pod to be deleted on bravo", func() bool {
		return len(h.Lab.Writes(t, "bravo", "DELETE", podsPath)) > 0
	})
	h.WaitGone("Delete pods")
	del := h.Lab.Writes(t, "bravo", "DELETE", podsPath)
	require.Len(t, del, 1)
	assert.Equal(t, podsPath+"web-bravo-2", del[0].Path)
	// Give a wrong second delete, or a delete on another cluster, time to show.
	h.Never("another delete was sent", func() bool {
		return len(h.Lab.Writes(t, "bravo", "DELETE", "/")) > 1 ||
			len(h.Lab.Writes(t, "alpha", "DELETE", "/")) > 0 ||
			len(h.Lab.Writes(t, "charlie", "DELETE", "/")) > 0
	}, 2*time.Second)
	_, ok := h.Cluster("bravo").Get(podGVR, "default", "web-bravo-2")
	assert.False(t, ok)
}

// An outage of one cluster leaves k9s running, shows in the header and title,
// and heals when the cluster is back.
func TestClusterOutage(t *testing.T) {
	t.Parallel()

	h := startFleet(t, e2e.Options{})
	allReady(h)
	bravo := h.Cluster("bravo")

	bravo.SetReachable(false)
	h.WaitFor("(2/3 ready)", time.Minute)
	// The title names how many are down and how.
	s := h.WaitFor(regexp.MustCompile(`2/3 · 1 (?:stale|offline)`), time.Minute)
	assert.Contains(t, s, "web-alpha-1", "the healthy clusters keep their rows")
	assert.Contains(t, s, "web-charlie-3")

	bravo.SetReachable(true)
	h.WaitFor("(3/3 ready)", time.Minute)
	h.WaitFor("live · 3/3")
	h.WaitFor("web-bravo-1")
}

// A change in any cluster of the fleet shows within moments, whatever the
// refresh rate is.
func TestChangesShowWithoutWaitingForTheRefresh(t *testing.T) {
	t.Parallel()

	h := startFleet(t, e2e.Options{Config: slowRefresh})

	h.Cluster("charlie").Add(e2e.RunningPod("default", "latecomer"))
	h.WaitFor("latecomer", 5*time.Second)

	h.Cluster("charlie").Delete(podGVR, "default", "latecomer")
	h.WaitGone("latecomer", 5*time.Second)
}

const touchPlugin = `plugins:
  touch:
    shortCut: Shift-T
    description: Touch
    scopes: [pods]
    command: sh
    background: true
    args:
      - -c
      - echo "$CONTEXT" > %s/$NAME
`

// A slow refresh keeps the rows of a cluster that went down for a long while,
// stale, instead of dropping them. A cluster is Failed, rather than Degraded,
// at its first failed health check.
const slowRefresh = `k9s:
  skipLatestRevCheck: true
  refreshRate: 30
  maxConnRetry: 1
`

// A plugin runs with the context of the row it is pressed on, and is refused,
// without running, on a stale row of a cluster that is down.
func TestPluginOnRows(t *testing.T) {
	t.Parallel()

	out := t.TempDir()
	h := startFleet(t, e2e.Options{Plugins: fmt.Sprintf(touchPlugin, out), Config: slowRefresh})
	allReady(h)

	filterTo(h, "web-bravo-1", 1)
	h.Press("Shift-T")
	h.Eventually("the plugin to write its file", func() bool {
		_, err := os.Stat(filepath.Join(out, "web-bravo-1"))
		return err == nil
	})
	got, err := os.ReadFile(filepath.Join(out, "web-bravo-1"))
	require.NoError(t, err)
	assert.Equal(t, "bravo\n", string(got))

	h.Press("Esc")
	h.WaitFor("web-charlie-3")
	filterTo(h, "web-charlie-1", 1)
	h.Cluster("charlie").SetReachable(false)
	h.WaitFor("(2/3 ready)", time.Minute)
	h.WaitFor("web-charlie-1")
	h.Press("Shift-T")
	h.WaitFlash("plugin refused", "charlie", "is unreachable")
	h.Never("the plugin ran on a cluster that is down", func() bool {
		_, err := os.Stat(filepath.Join(out, "web-charlie-1"))
		return err == nil
	}, 2*time.Second)
}
