// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
)

// widgetsConfig refreshes every 5 seconds: what shows sooner is told of.
const widgetsConfig = `k9s:
  skipLatestRevCheck: true
  refreshRate: 5
`

func seedWidgets(name string, c *fakecluster.Cluster) {
	seedWorkloads(name, c)
	c.AddCRD("example.com", "v1", "widgets", "Widget", true)
	for i := 1; i <= 3; i++ {
		c.Add(fakecluster.NewObject("example.com/v1", "Widget", "default", fmt.Sprintf("w-%s-%d", name, i)))
	}
}

// widgetLists counts the listings of widgets as a server rendered table.
func widgetLists(c *fakecluster.Cluster) int {
	var n int
	for _, r := range c.Requests() {
		if strings.HasPrefix(r.Path, "/apis/example.com/v1/") && strings.HasSuffix(r.Path, "/widgets") && strings.Contains(r.RawQuery, "includeObject") {
			n++
		}
	}

	return n
}

// A custom resource view shows a change long before the refresh is due, and is
// not listed again until there is one.
func TestCRDViewFollowsChanges(t *testing.T) {
	t.Parallel()

	h := e2e.Start(t, e2e.Options{Clusters: 1, Seed: seedWidgets, Config: widgetsConfig})
	h.WaitFor("web-alpha-3")
	h.Type(":widgets\n")
	h.WaitFor("w-alpha-3")
	c := h.Cluster("alpha")

	time.Sleep(time.Second)
	lists := widgetLists(c)
	h.Never("a listing while nothing changes", func() bool { return widgetLists(c) != lists }, 2*time.Second)

	c.Add(fakecluster.NewObject("example.com/v1", "Widget", "default", "w-alpha-new"))
	h.WaitFor("w-alpha-new", 2*time.Second)
	assert.Equal(t, lists+1, widgetLists(c))
}

// In a fleet, only the cluster that changed is listed again.
func TestCRDViewFollowsChangesInFleet(t *testing.T) {
	t.Parallel()

	h := startFleet(t, e2e.Options{Seed: seedWidgets, Config: widgetsConfig})
	h.Type(":widgets\n")
	h.WaitFor("w-charlie-3")

	time.Sleep(time.Second)
	lists := map[string]int{}
	for _, n := range []string{"alpha", "bravo", "charlie"} {
		lists[n] = widgetLists(h.Cluster(n))
	}
	h.Never("a listing while nothing changes", func() bool {
		for n, l := range lists {
			if widgetLists(h.Cluster(n)) != l {
				return true
			}
		}

		return false
	}, 2*time.Second)

	h.Cluster("bravo").Add(fakecluster.NewObject("example.com/v1", "Widget", "default", "w-bravo-new"))
	h.WaitFor("w-bravo-new", 2*time.Second)
	for n, l := range lists {
		want := l
		if n == "bravo" {
			want++
		}
		assert.Equal(t, want, widgetLists(h.Cluster(n)), n)
	}
}
