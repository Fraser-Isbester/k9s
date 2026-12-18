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

const (
	promNS  = "monitoring"
	promSvc = "http:prometheus-operated:9090"
)

// gpuConfig binds alpha and bravo to a Prometheus behind the API server. charlie
// has GPUs and no source.
const gpuConfig = `k9s:
  skipLatestRevCheck: true
  refreshRate: 1
  metrics:
    sources:
      prom:
        type: prometheus
        service: {namespace: monitoring, name: prometheus-operated, port: "9090", scheme: http}
    contexts:
      alpha: {source: prom}
      bravo: {source: prom}
`

// seedGPUs gives each cluster a node of GPUs with pods on it. alpha and bravo
// have an exporter, charlie has none.
func seedGPUs(name string, c *fakecluster.Cluster) {
	seedWorkloads(name, c)
	started := time.Now().Add(-time.Hour)
	switch name {
	case "alpha":
		c.Add(fakecluster.GPUNode("gpu-a1", 2), e2e.RunningPod("default", "plain-alpha"),
			fakecluster.GPUPod("ml", "train-alpha", "gpu-a1", 2, started))
		c.SetPrometheus(promNS, promSvc, (&fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading {
			return []fakecluster.GPUReading{
				{Node: "gpu-a1", UUID: "GPU-a0", Index: "0", Model: "NVIDIA A100", Util: 96, MemUsedMiB: 38000, MemFreeMiB: 3000, Temp: 71, Power: 310, Namespace: "ml", Pod: "train-alpha", WindowMax: 99, WindowCount: 40},
				{Node: "gpu-a1", UUID: "GPU-a1", Index: "1", Model: "NVIDIA A100", Util: 88, MemUsedMiB: 36000, MemFreeMiB: 5000, Temp: 69, Power: 290, Namespace: "ml", Pod: "train-alpha", WindowMax: 95, WindowCount: 40},
			}
		}}).Answer)
	case "bravo":
		c.Add(fakecluster.GPUNode("gpu-b1", 2), fakecluster.GPUPod("vision", "infer-bravo", "gpu-b1", 1, started))
		c.SetPrometheus(promNS, promSvc, (&fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading {
			return []fakecluster.GPUReading{
				{Node: "gpu-b1", UUID: "GPU-b0", Index: "0", Model: "NVIDIA L4", Util: 2, MemUsedMiB: 120, MemFreeMiB: 23000, Temp: 41, Power: 32, Namespace: "vision", Pod: "infer-bravo", WindowMax: 3, WindowCount: 40},
				{Node: "gpu-b1", UUID: "GPU-b1", Index: "1", Model: "NVIDIA L4", Util: 55, MemUsedMiB: 9000, MemFreeMiB: 14000, Temp: 60, Power: 70},
			}
		}}).Answer)
	case "charlie":
		c.Add(fakecluster.GPUNode("gpu-c1", 4), fakecluster.GPUPod("batch", "job-charlie", "gpu-c1", 3, started))
	}
}

func startGPUFleet(t *testing.T, cols, rows int) *e2e.Harness {
	t.Helper()

	h := e2e.Start(t, e2e.Options{
		Clusters: fleetSize, Args: []string{"--contexts", e2e.ContextList(fleetSize)},
		Cols: cols, Rows: rows, Seed: seedGPUs, Config: gpuConfig,
	})
	h.WaitFor("(3/3 ready)", time.Minute)
	// The pods it opens on: keys sent before they show go to a view about to
	// be replaced.
	h.WaitFor("web-charlie-3")

	return h
}

// The GPU view lists the devices of every cluster that has any, tells the one
// that has no source, and fits the screen it is on.
func TestGPUView(t *testing.T) {
	t.Parallel()

	for _, sz := range []struct {
		name       string
		cols, rows int
	}{{"gpu_fleet_200x50", 200, 50}, {"gpu_fleet_120x35", 120, 35}, {"gpu_fleet_80x24", 80, 24}} {
		t.Run(sz.name, func(t *testing.T) {
			h := startGPUFleet(t, sz.cols, sz.rows)
			h.Type(":gpu\n")
			h.WaitFor("train-alpha")
			h.WaitFor("infer-bravo")
			h.WaitFor("job-charlie")
			s := h.WaitFor(regexp.MustCompile(`no (GPU )?metrics:`))
			assert.Contains(t, s, "alloc 6/8", "the GPUs the pods ask for, out of those the nodes have")
			// bravo's source can still be pending here, so compare once both
			// Prometheus clusters report rather than against whichever comes first.
			h.WaitFor("Metrics: prom 2 · ms 1", 2*time.Minute)
			h.Golden(sz.name)
		})
	}
}

// The GPU line of the header adds up the clusters.
func TestGPUHeaderLine(t *testing.T) {
	t.Parallel()

	h := startGPUFleet(t, 200, 50)

	s := h.WaitFor(regexp.MustCompile(`GPU: +alloc 6/8 · util \d+%`))
	assert.Contains(t, s, "Metrics:")
	assert.LessOrEqual(t, strings.Count(headerOf(s), "\n"), 7, "the header has room for no more")
}

// headerOf returns the lines above the first table frame.
func headerOf(screen string) string {
	if i := strings.Index(screen, "┌"); i > 0 {
		return screen[:i]
	}

	return screen
}

// A cluster with GPUs shows them in its pod and node tables. One without looks
// as it always did.
func TestGPUColumns(t *testing.T) {
	t.Parallel()

	h := startGPUFleet(t, 200, 50)
	h.WaitFor("plain-alpha")
	h.Press("0") // All namespaces.
	h.WaitFor("train-alpha")
	// The clusters fill the table in as they answer.
	s := h.WaitUntil("the pods of every cluster", func(s string) bool {
		for _, want := range []string{"web-bravo-1", "job-charlie", "dns-charlie-1", "GPU%"} {
			if !strings.Contains(s, want) {
				return false
			}
		}

		return true
	})

	hdr := regexp.MustCompile(`(?m)^│ ?NAMESPACE.*$`).FindString(s)
	require.NotEmpty(t, hdr, s)
	for _, col := range []string{"GPU", "GPU%", "GMEM"} {
		assert.Contains(t, hdr, col)
	}
	row := func(name string) string {
		return regexp.MustCompile(`(?m)^.*\b` + name + `\b.*$`).FindString(s)
	}
	assert.Regexp(t, `\b2 +92% +72\.3Gi\b`, row("train-alpha"), "two GPUs, 96 and 88% busy")
	assert.Regexp(t, `\b3 +n/a +n/a\b`, row("job-charlie"), "no source: unknown, not zero")
	for _, plain := range []string{"web-alpha-1", "web-bravo-2", "dns-charlie-1"} {
		r := row(plain)
		require.NotEmpty(t, r, plain)
		assert.Regexp(t, `node-1 +[a-z]+ +\S+ *│$`, r, "pods that ask for no GPU have nothing to tell: only their cluster and age follow the node")
	}

	h.Type(":nodes\n")
	h.WaitFor("gpu-a1")
	s = h.WaitFor("GMEM%")
	assert.Contains(t, s, "2/2", "gpu-a1: both GPUs asked for")
	h.Golden("gpu_nodes_200x50")
}

// A single cluster without GPUs has no GPU column anywhere.
func TestNoGPUNoColumns(t *testing.T) {
	t.Parallel()

	h := e2e.Start(t, e2e.Options{Args: []string{"--context", "alpha"}, Config: gpuConfig, Seed: func(name string, c *fakecluster.Cluster) {
		seedWorkloads(name, c)
		c.Add(fakecluster.NewObject("v1", "Node", "", "plain-node"))
	}})
	noGPU := func(s, view string) {
		for _, col := range []string{"GPU%", "GMEM"} {
			assert.NotContains(t, s, col, view)
		}
	}
	noGPU(h.WaitFor("web-alpha-3"), "pods")
	h.Type(":nodes\n")
	noGPU(h.WaitFor("plain-node"), "nodes")
}
