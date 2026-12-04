// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// nvidiaGPU is the resource the NVIDIA device plugin advertises.
const nvidiaGPU = "nvidia.com/gpu"

// GPUNode returns a node that can allocate n GPUs of the NVIDIA device plugin.
func GPUNode(name string, n int) *unstructured.Unstructured {
	o := NewObject(verV1, "Node", "", name)
	o.Object["status"] = map[string]any{
		"capacity":    map[string]any{nvidiaGPU: strconv.Itoa(n)},
		"allocatable": map[string]any{nvidiaGPU: strconv.Itoa(n)},
	}

	return o
}

// GPUPod returns a running pod on a node that asks for n GPUs.
func GPUPod(ns, name, node string, n int, started time.Time) *unstructured.Unstructured {
	o := Pod(ns, name)
	o.Object["spec"] = map[string]any{
		"nodeName": node,
		"containers": []any{map[string]any{
			"name": "main", "image": "img",
			"resources": map[string]any{
				"requests": map[string]any{nvidiaGPU: strconv.Itoa(n)},
				"limits":   map[string]any{nvidiaGPU: strconv.Itoa(n)},
			},
		}},
	}
	o.Object["status"] = map[string]any{
		"phase":     "Running",
		"startTime": started.UTC().Format(time.RFC3339),
	}

	return o
}

// GPUReading is what a GPU exporter says of a device.
type GPUReading struct {
	Node, UUID, Index, Model string
	Util                     float64
	MemUsedMiB, MemFreeMiB   float64
	Temp, Power              float64
	// Namespace and Pod are the holder. None if blank.
	Namespace, Pod string
	// WindowMax and WindowCount are the peak utilization and the number of
	// samples of the idle window. The window is not reported if the count is 0.
	WindowMax   float64
	WindowCount int
	// SampleAge is how long ago the exporter reported.
	SampleAge time.Duration
}

// GPUExporter answers the queries of the GPU view as a Prometheus that scrapes
// DCGM exporters would.
type GPUExporter struct {
	// Readings tells the devices.
	Readings func() []GPUReading
	// NodeLabel is the label that names the node: Hostname if blank.
	NodeLabel string
	// Plain has the holder in pod and namespace, instead of exported_pod and
	// exported_namespace.
	Plain bool
	// MultiCluster makes the Prometheus hold the series of several clusters.
	MultiCluster bool
}

// Answer is a handler for SetPrometheus.
func (g *GPUExporter) Answer(q string) (status int, body string) {
	now := time.Now()
	switch {
	case q == "vector(1)":
		return http.StatusOK, PromVector(now, PromSample{Value: "1"})
	case strings.HasPrefix(q, "count(count by (cluster)"):
		n := "1"
		if g.MultiCluster {
			n = "2"
		}

		return http.StatusOK, PromVector(now, PromSample{Value: n})
	}

	rr := g.Readings()
	var ss []PromSample
	add := func(r *GPUReading, name, v string) {
		ss = append(ss, PromSample{Labels: g.labels(r, name), Value: v})
	}
	for i := range rr {
		r := &rr[i]
		switch {
		case strings.HasPrefix(q, "{__name__=~"):
			f := func(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }
			add(r, "DCGM_FI_DEV_GPU_UTIL", f(r.Util))
			add(r, "DCGM_FI_DEV_FB_USED", f(r.MemUsedMiB))
			add(r, "DCGM_FI_DEV_FB_FREE", f(r.MemFreeMiB))
			add(r, "DCGM_FI_DEV_GPU_TEMP", f(r.Temp))
			add(r, "DCGM_FI_DEV_POWER_USAGE", f(r.Power))
		case strings.HasPrefix(q, "timestamp("):
			age := r.SampleAge
			add(r, "", strconv.FormatInt(now.Add(-age).Unix(), 10))
		case strings.HasPrefix(q, "max_over_time(") && r.WindowCount > 0:
			add(r, "", strconv.FormatFloat(r.WindowMax, 'f', -1, 64))
		case strings.HasPrefix(q, "count_over_time(") && r.WindowCount > 0:
			add(r, "", strconv.Itoa(r.WindowCount))
		}
	}

	return http.StatusOK, PromVector(now, ss...)
}

func (g *GPUExporter) labels(r *GPUReading, name string) map[string]string {
	node := g.NodeLabel
	if node == "" {
		node = "Hostname"
	}
	l := map[string]string{"UUID": r.UUID, "gpu": r.Index, "modelName": r.Model, node: r.Node}
	if name != "" {
		l["__name__"] = name
	}
	if r.Pod != "" {
		ns, pod := "namespace", "pod"
		if !g.Plain {
			ns, pod = "exported_namespace", "exported_pod"
		}
		l[ns], l[pod] = r.Namespace, r.Pod
	}

	return l
}
