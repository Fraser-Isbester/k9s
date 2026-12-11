// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e_test

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/e2e"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
)

// flowConfig binds alpha and bravo to a Prometheus behind the API server, and
// samples every second. charlie has no source. A source that fails is given up
// on after two seconds, so that a lane goes to no data within a test.
const flowConfig = `k9s:
  skipLatestRevCheck: true
  refreshRate: 1
  metrics:
    traffic:
      interval: 1s
      history: 3
    sources:
      p:
        type: prometheus
        service: {namespace: monitoring, name: prometheus, port: "9090", scheme: http}
        matchers: 'cluster="${context}"'
        ttl: 500ms
        staleAfter: 2s
    contexts:
      alpha: {source: p}
      bravo: {source: p}
`

var webLabels = map[string]string{"app": "web"}

// flowFleet is the mesh of the tests, with the exporters of the clusters that
// have a Prometheus.
type flowFleet struct {
	exporters map[string]*fakecluster.IstioExporter
}

func newFlowFleet() *flowFleet {
	f := &flowFleet{exporters: map[string]*fakecluster.IstioExporter{}}
	for _, n := range []string{"alpha", "bravo"} {
		f.exporters[n] = &fakecluster.IstioExporter{
			Sel:      prom.TrafficSel{Namespace: "shop", Service: "web", MeshID: n, Matchers: fmt.Sprintf("cluster=%q", n)},
			M:        prom.DefaultTrafficMetrics(),
			Window:   time.Minute,
			Lookback: time.Hour,
			Present:  true,
			P50:      12, P99: 85,
			Others: promNodes(2),
		}
	}
	f.exporters["alpha"].Inbound = map[string]float64{"alpha": 120, "bravo": 30}
	f.exporters["alpha"].Errors = map[string]float64{"bravo": 1.5}
	f.exporters["alpha"].Pods = map[string]float64{"web-v1-6f8d9c7b54-a1b2c": 90, "web-v1-6f8d9c7b54-a3d4e": 60}
	f.exporters["bravo"].Inbound = map[string]float64{"alpha": 12, "bravo": 80}
	f.exporters["bravo"].Errors = map[string]float64{}
	f.exporters["bravo"].Pods = map[string]float64{"web-v1-6f8d9c7b54-b1b2c": 50, "web-v1-6f8d9c7b54-b3d4e": 42}

	return f
}

func (f *flowFleet) seed(name string, c *fakecluster.Cluster) {
	seedWorkloads(name, c)
	e2e.SeedMesh(name, c, e2e.MeshOptions{Region: "r-" + name, Zone: "z-" + name})
	e2e.SeedSelectorService(c, "shop", "web", map[string]string{"app": "web"})
	pods := map[string][]string{"alpha": {"a1b2c", "a3d4e"}, "bravo": {"b1b2c", "b3d4e"}, "charlie": {"c1b2c"}}[name]
	for _, p := range pods {
		c.Add(e2e.SidecarPod("shop", "web-v1-6f8d9c7b54-"+p, webLabels, true))
	}
	if x, ok := f.exporters[name]; ok {
		c.SetPrometheus("monitoring", "http:prometheus:9090", x.Answer)
	}
}

func startFlowFleet(t *testing.T, cols, rows int, config string) (*e2e.Harness, *flowFleet) {
	t.Helper()

	f := newFlowFleet()
	h := e2e.Start(t, e2e.Options{
		Clusters: fleetSize, Args: []string{"--contexts", e2e.ContextList(fleetSize)},
		Cols: cols, Rows: rows, Seed: f.seed, Config: config,
	})
	h.WaitFor("web-charlie-3")
	allReady(h)

	return h, f
}

var (
	flowTitle  = regexp.MustCompile(`flow\(shop/web\)`)
	bravoNoRPS = regexp.MustCompile(`bravo\s+failed`)
	charlieNo  = regexp.MustCompile(`charlie\s+no data . no Prometheus reach`)
)

// The flow view follows a service across the fleet: a lane per cluster with
// what it serves, says by name which cluster has no data and why, follows what
// the sources say, and goes on to the pods and the traffic of the service.
func TestFlowView(t *testing.T) {
	h, f := startFlowFleet(t, 120, 40, flowConfig)

	// From the services, with Shift-I on the one under the cursor: one row for
	// the service on the three clusters.
	h.Type(":svc shop\n")
	h.WaitFor("services(shop)")
	filterTo(h, "web", 1)
	h.Press("Shift-I")
	h.WaitFor(flowTitle)
	h.WaitFor(charlieNo)
	s := h.WaitFor(regexp.MustCompile(`alpha\s.*\s150\.0\s`))
	assert.Contains(t, s, "alpha")
	assert.Contains(t, s, "bravo")

	// A source that fails is said so, by name, and is never shown as zero.
	f.exporters["bravo"].Update(func(e *fakecluster.IstioExporter) { e.Fail = 503 })
	s = h.WaitFor(bravoNoRPS)
	for _, l := range regexp.MustCompile(`(?m)^.*bravo\s+failed.*$`).FindAllString(s, -1) {
		assert.NotRegexp(t, `\b0\.0\b`, l)
	}

	// The others go on.
	f.exporters["alpha"].Update(func(e *fakecluster.IstioExporter) { e.Inbound = map[string]float64{"alpha": 300, "bravo": 30} })
	h.WaitFor(regexp.MustCompile(`alpha\s.*\s330\.0\s`))

	// A source that recovers is read again.
	f.exporters["bravo"].Update(func(e *fakecluster.IstioExporter) { e.Fail = 0 })
	h.WaitUntil("bravo to be back", func(s string) bool { return !bravoNoRPS.MatchString(s) })

	// Into the pods of a lane, then back.
	h.Press("Enter")
	h.WaitFor("web-v1-")
	h.Press("Escape")
	h.WaitFor(flowTitle)

	// d goes on to the traffic of the service.
	h.Press("d")
	h.WaitFor("traffic(")
}

// A pod that starts is shown with no query to the source: what the clusters
// say is read once in a while, who the pods are is watched.
func TestFlowFollowsPods(t *testing.T) {
	slow := strings.Replace(flowConfig, "interval: 1s", "interval: 10m", 1)
	h, f := startFlowFleet(t, 120, 40, slow)

	h.Type(":flow shop/web\n")
	h.WaitFor(flowTitle)
	h.WaitFor(charlieNo)
	h.WaitFor(regexp.MustCompile(`alpha\s.*\s150\.0\s`))
	h.WaitFor("2 pods")
	asked := f.exporters["alpha"].Queries.Load()

	h.Lab.Cluster(t, "alpha").Add(e2e.SidecarPod("shop", "web-v1-6f8d9c7b54-a9z9z", webLabels, true))
	h.WaitFor("3 pods")
	assert.Equal(t, asked, f.exporters["alpha"].Queries.Load(), "a pod that starts is no reason to ask the source")
}

// Every size reads: the flows line names clusters by what tells them apart, and
// nothing is cut but the end of a line.
func TestFlowSizes(t *testing.T) {
	for _, sz := range []struct{ cols, rows int }{{80, 24}, {120, 40}, {200, 60}} {
		name := fmt.Sprintf("flow_fleet_%dx%d", sz.cols, sz.rows)
		t.Run(name, func(t *testing.T) {
			h, _ := startFlowFleet(t, sz.cols, sz.rows, flowConfig)
			h.Type(":flow shop/web\n")
			h.WaitFor(flowTitle)
			h.WaitFor(charlieNo)
			h.WaitFor(regexp.MustCompile(`alpha\s.*\s150\.0\s`))
			if sz.cols > 80 {
				// The trend of a lane holds as many samples as are kept.
				h.WaitFor(regexp.MustCompile(`alpha\s.*█{3}\s+│`))
			}
			h.Golden(name)
		})
	}
}

// The lanes through time: one for each cluster, in the frame of the view. A
// cluster that can't be read says why on its lane, whatever it was before, and
// one whose source says it holds no series of the service has drained, which
// is a zero.
func TestFlowThroughTime(t *testing.T) {
	// Long enough that what drained stays in the window while it is read.
	h, f := startFlowFleet(t, 160, 40, strings.Replace(flowConfig, "history: 3", "history: 60", 1))

	h.Type(":flow shop/web\n")
	h.WaitFor(flowTitle)
	h.WaitFor(regexp.MustCompile(`alpha\s.*\s150\.0\s`))

	h.Press("t")
	chart := h.WaitFor("scale: lanes 0 to")
	assert.Regexp(t, flowTitle, chart, "the frame stays")
	assert.Regexp(t, `share of 2/3 clusters`, chart, "and the bottom line")
	for _, n := range []string{"alpha", "bravo", "charlie", "total"} {
		assert.Contains(t, chart, n)
	}
	assert.Contains(t, chart, "▶ alpha", "the first cluster is selected")
	assert.Regexp(t, `charlie\s.*no data . no Prometheus`, chart, "no source is no reading, not zero")

	// One that answers that it carries nothing of the service has drained.
	f.exporters["bravo"].Update(func(e *fakecluster.IstioExporter) { e.Inbound = map[string]float64{} })
	h.WaitFor(regexp.MustCompile(`bravo\s.*drained`))

	// A cluster that fails is named with why, and is not a drained one.
	f.exporters["bravo"].Update(func(e *fakecluster.IstioExporter) { e.Fail = 503 })
	h.WaitFor(regexp.MustCompile(`bravo\s.*failed`))

	// The cursor picks the cluster that enter and the other keys act on.
	h.Press("Down")
	h.WaitFor("▶ bravo")
	h.Press("s")
	h.WaitFor("scale: each lane to its own max")
	h.Press("Enter")
	h.WaitFor("web-v1-")
	h.Press("Escape")
	h.WaitFor("scale: each lane to its own max")

	// t goes back to the picture of now.
	h.Press("t")
	h.WaitFor("TREND")
}
