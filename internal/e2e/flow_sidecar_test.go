// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"regexp"
	"sync"
	"testing"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
)

// sidecarConfig binds no metrics source at all: the traffic is read from the
// sidecars of the pods, with the credentials of the user.
const sidecarConfig = `k9s:
  skipLatestRevCheck: true
  refreshRate: 1
  metrics:
    traffic:
      interval: 1s
      history: 3
`

// sidecarFleet is a mesh without a Prometheus: its pods serve their own stats.
type sidecarFleet struct {
	mx sync.Mutex
	// stats are the sidecars of the pods of the service, by cluster.
	stats map[string][]*fakecluster.SidecarStats
	// bystanders are pods of another service, which must never be read.
	bystanders []*fakecluster.SidecarStats
}

// podRates are what the pods of each cluster serve, per second and by source
// cluster, so that alpha has 120 rps, bravo 61 and charlie cannot be read.
var podRates = map[string][]map[string]float64{
	"alpha":   {{"alpha": 40, "bravo": 20}, {"alpha": 40, "bravo": 20}},
	"bravo":   {{"alpha": 7, "bravo": 30}, {"alpha": 4, "bravo": 20}},
	"charlie": {{"alpha": 1}},
}

func newSidecarFleet() *sidecarFleet {
	return &sidecarFleet{stats: map[string][]*fakecluster.SidecarStats{}}
}

func (f *sidecarFleet) seed(name string, c *fakecluster.Cluster) {
	seedWorkloads(name, c)
	e2e.SeedMesh(name, c, e2e.MeshOptions{Region: "r-" + name, Zone: "z-" + name})
	e2e.SeedSelectorService(c, "shop", "web", webLabels)
	f.mx.Lock()
	defer f.mx.Unlock()
	for i, rates := range podRates[name] {
		pod := "web-v1-6f8d9c7b54-" + string(rune('a'+i)) + name[:1] + "b2c"
		c.Add(e2e.SidecarPod("shop", pod, webLabels, true))
		st := &fakecluster.SidecarStats{Namespace: "shop", Service: "web", MeshID: name, Rates: rates}
		if name == "alpha" {
			st.Errors = map[string]float64{"bravo": 1}
		}
		f.stats[name] = append(f.stats[name], st)
		c.HandlePodProxy("shop", pod, st)
	}
	// Another service of the namespace, with a sidecar of its own.
	bystander := &fakecluster.SidecarStats{Namespace: "shop", Service: "ratings", MeshID: name, Rates: map[string]float64{"alpha": 1}}
	other := e2e.SidecarPod("shop", "ratings-v1-6f8d9c7b54-x1y2z", map[string]string{"app": "ratings"}, true)
	c.Add(other)
	c.HandlePodProxy("shop", other.GetName(), bystander)
	f.bystanders = append(f.bystanders, bystander)
	if name == "charlie" {
		// The user may not read the pods through the API server there.
		c.Deny("get", "pods/proxy")
	}
}

func startSidecarFleet(t *testing.T, cols, rows int) (*e2e.Harness, *sidecarFleet) {
	t.Helper()

	f := newSidecarFleet()
	h := e2e.Start(t, e2e.Options{
		Clusters: fleetSize, Args: []string{"--contexts", e2e.ContextList(fleetSize)},
		Cols: cols, Rows: rows, Seed: f.seed, Config: sidecarConfig,
	})
	h.WaitFor("web-charlie-3")
	allReady(h)

	return h, f
}

var (
	sidecarsAlpha   = regexp.MustCompile(`alpha\s.*\s1[12]\d\.\d\s`)
	sidecarsBravo   = regexp.MustCompile(`bravo\s.*\s[56]\d\.\d\s`)
	sidecarsCharlie = regexp.MustCompile(`charlie\s+failed . sidecars: forbidden: needs get on pods/proxy`)
)

// With no Prometheus at all the flow view reads the sidecars of the pods: the
// first sample has nothing to compare with, the next has rates. A cluster
// where the user may not read the pods' proxy is named, with what to do.
func TestFlowFromSidecars(t *testing.T) {
	h, f := startSidecarFleet(t, 120, 40)

	h.Type(":flow shop/web\n")
	h.WaitFor(flowTitle)
	h.WaitFor(sidecarsAlpha)
	h.WaitFor(sidecarsBravo)
	s := h.WaitFor(sidecarsCharlie)
	h.WaitFor("▶ alpha · sidecars")
	assert.NotRegexp(t, `charlie.*\b0\.0\b`, s, "a lane that can't be read is not zero")

	f.check(t)
}

// check holds what was asked of the pods to what may be: only the stats, only
// the pods of the service, and nothing where the user may not read them.
func (f *sidecarFleet) check(t *testing.T) {
	t.Helper()

	f.mx.Lock()
	defer f.mx.Unlock()
	for _, st := range f.stats["alpha"] {
		assert.Greater(t, st.Scrapes.Load(), int64(1), "read again and again, for there are rates")
	}
	for name, pods := range f.stats {
		for _, st := range pods {
			assert.Zero(t, st.Refused.Load(), "%s: only the stats are asked for", name)
			if name == "charlie" {
				assert.Zero(t, st.Scrapes.Load(), "charlie: the user may not read pods/proxy there")
			}
		}
	}
	for _, st := range f.bystanders {
		assert.Zero(t, st.Scrapes.Load()+st.Refused.Load(), "pods of other services are not read")
	}
}

// The look of it, with the figures that the clock makes masked.
func TestFlowSidecarsLook(t *testing.T) {
	h, _ := startSidecarFleet(t, 120, 40)
	h.Type(":flow shop/web\n")
	h.WaitFor(flowTitle)
	h.WaitFor(sidecarsAlpha)
	h.WaitFor(sidecarsBravo)
	h.WaitFor(sidecarsCharlie)
	h.WaitFor(regexp.MustCompile(`alpha\s.*█{3}\s+│`))
	h.Mask(`\b\d{1,3}\.\d\b`, "~n")
	h.Mask(`\b\d{1,3}%`, "~%")
	h.Golden("flow_sidecars_120x40")
}
