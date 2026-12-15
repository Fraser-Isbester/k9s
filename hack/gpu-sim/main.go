// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Command gpu-sim spins up a self-contained local multi-cluster GPU + vLLM
// simulator backed by internal/fakecluster so k9s's :gpu views, topology domain
// rollups (Shift-T), hardware fault badges, straggler/zombie detection, and
// agent gpu_summary / inference_metrics tools can be exercised live in seconds.
package main

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/fakecluster"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/clientcmd/api"
)

const (
	simDir      = "/tmp/k9s-gpu-sim"
	promNS      = "monitoring"
	promSvc     = "http:prometheus-operated:9090"
	gpusPerNode = 4

	condTrue        = "True"
	fieldStatus     = "status"
	fieldType       = "type"
	labelGPUProduct = "nvidia.com/gpu.product"
	labelTopoZone   = "topology.kubernetes.io/zone"

	nsDefault   = "default"
	nsInference = "inference"
	nsMLDev     = "ml-dev"
	nsTraining  = "training"

	modelGB200 = "NVIDIA GB200"
	modelH100  = "NVIDIA H100 80GB HBM3"
	modelH200  = "NVIDIA H200"

	nodeGB200East01 = "gb200-east-01"
	nodeGB200East02 = "gb200-east-02"
	nodeH100West01  = "h100-west-01"
	nodeH100West02  = "h100-west-02"
	nodeH200EU01    = "h200-eu-01"

	podVLLMLlama0     = "vllm-llama-70b-0"
	podVLLMLlama1     = "vllm-llama-70b-1"
	podVLLMLlamaWest0 = "vllm-llama-70b-west-0"
	podVLLMQwen0      = "vllm-qwen-32b-0"
	podPyTorchFSDP0   = "pytorch-fsdp-train-0"

	imgVLLM = "vllm/vllm-openai:v0.7.3"
)

// simTB adapts testing.TB so internal/fakecluster can be driven from a
// standalone CLI binary without a test runner.
type simTB struct {
	testing.TB
	dir      string
	mx       sync.Mutex
	cleanups []func()
}

func (*simTB) Helper() {}

func (s *simTB) Cleanup(fn func()) {
	s.mx.Lock()
	defer s.mx.Unlock()
	s.cleanups = append(s.cleanups, fn)
}

func (s *simTB) runCleanups() {
	s.mx.Lock()
	fns := append([]func(){}, s.cleanups...)
	s.cleanups = nil
	s.mx.Unlock()

	for i := len(fns) - 1; i >= 0; i-- {
		fns[i]()
	}
}

func (s *simTB) TempDir() string {
	if err := os.MkdirAll(s.dir, 0o750); err != nil {
		s.Fatalf("unable to create temp dir %s: %v", s.dir, err)
	}
	return s.dir
}

func (s *simTB) Fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "gpu-sim fatal: "+format+"\n", args...)
	s.runCleanups()
	os.Exit(1)
}

func (*simTB) Errorf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "gpu-sim error: "+format+"\n", args...)
}

func (*simTB) Logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "gpu-sim: "+format+"\n", args...)
}

// simPodRef identifies a Kubernetes pod sharing a simulated physical GPU.
type simPodRef struct {
	Namespace, Pod string
}

// simGPU describes one simulated GPU device and its DCGM telemetry.
type simGPU struct {
	Node, UUID, Index, Model string
	Util                     float64
	MemUsedMiB, MemFreeMiB   float64
	Temp, Power              float64
	Namespace, Pod           string
	ExtraPods                []simPodRef
	WindowMax                float64
	WindowCount              int
	XIDError                 int
	ECCDBE                   int64
	NVLinkReplay             int64
	NVLinkCRC                int64
	PowerViolation           float64
	ThermalViolation         float64
	// DCGM profiling telemetry (ratios in 0..1; interconnect in GB/s, emitted as bytes/s).
	HasProf                  bool
	SMActive                 float64
	TensorActive             float64
	DRAMActive               float64
	NVLinkRxGBs, NVLinkTxGBs float64
	PCIeRxGBs, PCIeTxGBs     float64
	Jitter                   bool
}

func (g *simGPU) holders() []simPodRef {
	if g.Pod == "" && len(g.ExtraPods) == 0 {
		return []simPodRef{{}}
	}
	hh := make([]simPodRef, 0, 1+len(g.ExtraPods))
	if g.Pod != "" {
		hh = append(hh, simPodRef{Namespace: g.Namespace, Pod: g.Pod})
	}
	hh = append(hh, g.ExtraPods...)
	return hh
}

// simVLLM describes one simulated vLLM deployment's Prometheus metrics.
type simVLLM struct {
	Namespace       string
	ModelName       string
	Pod             string
	KVCacheUsage    float64 // ratio 0..1
	WaitingQueue    float64 // requests
	PreemptionsRate float64 // 1/s
	TTFTP99         float64 // seconds
	TPOTP99         float64 // seconds
	GenTokensPerSec float64 // tokens/s
}

// simPromExporter answers DCGM GPU and vLLM PromQL queries for a cluster.
type simPromExporter struct {
	started time.Time
	gpus    []simGPU
	vllm    []simVLLM
}

var (
	nsFilterRX    = regexp.MustCompile(`namespace="([^"]+)"`)
	modelFilterRX = regexp.MustCompile(`model_name="([^"]+)"`)
)

func (e *simPromExporter) Answer(q string) (status int, body string) {
	now := time.Now()
	switch {
	case q == "vector(1)":
		return http.StatusOK, fakecluster.PromVector(now, fakecluster.PromSample{Value: "1"})
	case strings.HasPrefix(q, "count(count by (cluster)"):
		return http.StatusOK, fakecluster.PromVector(now, fakecluster.PromSample{Value: "1"})
	case strings.Contains(q, "vllm:"):
		return http.StatusOK, e.answerVLLM(now, q)
	case strings.HasPrefix(q, "{__name__=~"):
		return http.StatusOK, e.answerGPUCurrent(now)
	case strings.HasPrefix(q, "timestamp("):
		return http.StatusOK, e.answerGPUTimestamp(now)
	case strings.HasPrefix(q, "max_over_time("):
		return http.StatusOK, e.answerGPUWindow(now, true)
	case strings.HasPrefix(q, "count_over_time("):
		return http.StatusOK, e.answerGPUWindow(now, false)
	default:
		return http.StatusOK, fakecluster.PromVector(now)
	}
}

func (e *simPromExporter) wave(now time.Time, phase float64) float64 {
	elapsed := now.Sub(e.started).Seconds()
	return math.Sin(elapsed/6.0 + phase)
}

func (*simPromExporter) gpuLabels(g *simGPU, holder simPodRef, metric string) map[string]string {
	l := map[string]string{
		"UUID":      g.UUID,
		"gpu":       g.Index,
		"modelName": g.Model,
		"Hostname":  g.Node,
	}
	if metric != "" {
		l["__name__"] = metric
	}
	if holder.Pod != "" {
		l["exported_namespace"] = holder.Namespace
		l["exported_pod"] = holder.Pod
		l["exported_container"] = "main"
	}
	return l
}

func (e *simPromExporter) answerGPUCurrent(now time.Time) string {
	var ss []fakecluster.PromSample
	add := func(g *simGPU, h simPodRef, name string, val float64, prec int) {
		ss = append(ss, fakecluster.PromSample{
			Labels: e.gpuLabels(g, h, name),
			Value:  strconv.FormatFloat(val, 'f', prec, 64),
		})
	}
	addInt := func(g *simGPU, h simPodRef, name string, val int64) {
		ss = append(ss, fakecluster.PromSample{
			Labels: e.gpuLabels(g, h, name),
			Value:  strconv.FormatInt(val, 10),
		})
	}

	for i := range e.gpus {
		g := &e.gpus[i]
		util, temp, power := g.Util, g.Temp, g.Power
		sm, tensor, dram := g.SMActive, g.TensorActive, g.DRAMActive
		nvRx, nvTx := g.NVLinkRxGBs, g.NVLinkTxGBs
		pcieRx, pcieTx := g.PCIeRxGBs, g.PCIeTxGBs
		if g.Jitter {
			w := e.wave(now, float64(i)*1.3)
			util = clamp(util+w*1.2, 0, 100)
			temp = clamp(temp+w*0.8, 25, 95)
			power = max(power+w*6.0, 20)
			if g.HasProf {
				sm = clamp(sm+w*0.015, 0, 1)
				tensor = clamp(tensor+w*0.015, 0, 1)
				dram = clamp(dram+w*0.015, 0, 1)
				if nvRx > 0 {
					nvRx = max(nvRx+w*4.0, 0)
				}
				if nvTx > 0 {
					nvTx = max(nvTx+w*4.0, 0)
				}
				if pcieRx > 0 {
					pcieRx = max(pcieRx+w*0.4, 0)
				}
				if pcieTx > 0 {
					pcieTx = max(pcieTx+w*0.4, 0)
				}
			}
		}

		// A physical GPU shared by multiple pods (time-sliced) is emitted once per holder.
		for _, h := range g.holders() {
			add(g, h, "DCGM_FI_DEV_GPU_UTIL", util, 1)
			add(g, h, "DCGM_FI_DEV_FB_USED", g.MemUsedMiB, 1)
			add(g, h, "DCGM_FI_DEV_FB_FREE", g.MemFreeMiB, 1)
			add(g, h, "DCGM_FI_DEV_GPU_TEMP", temp, 1)
			add(g, h, "DCGM_FI_DEV_POWER_USAGE", power, 1)

			if g.HasProf {
				add(g, h, "DCGM_FI_PROF_SM_ACTIVE", sm, 3)
				add(g, h, "DCGM_FI_PROF_PIPE_TENSOR_ACTIVE", tensor, 3)
				add(g, h, "DCGM_FI_PROF_DRAM_ACTIVE", dram, 3)
				add(g, h, "DCGM_FI_PROF_NVLINK_RX_BYTES", nvRx*1e9, 0)
				add(g, h, "DCGM_FI_PROF_NVLINK_TX_BYTES", nvTx*1e9, 0)
				add(g, h, "DCGM_FI_PROF_PCIE_RX_BYTES", pcieRx*1e9, 0)
				add(g, h, "DCGM_FI_PROF_PCIE_TX_BYTES", pcieTx*1e9, 0)
			}

			if g.XIDError > 0 {
				addInt(g, h, "DCGM_FI_DEV_XID_ERRORS", int64(g.XIDError))
			}
			if g.ECCDBE > 0 {
				addInt(g, h, "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL", g.ECCDBE)
			}
			if g.NVLinkReplay > 0 {
				addInt(g, h, "DCGM_FI_DEV_NVLINK_REPLAY_ERROR_COUNT", g.NVLinkReplay)
			}
			if g.NVLinkCRC > 0 {
				addInt(g, h, "DCGM_FI_DEV_NVLINK_CRC_FLIT_ERROR_COUNT_TOTAL", g.NVLinkCRC)
			}
			if g.PowerViolation > 0 {
				add(g, h, "DCGM_FI_DEV_POWER_VIOLATION", g.PowerViolation, 1)
			}
			if g.ThermalViolation > 0 {
				add(g, h, "DCGM_FI_DEV_THERMAL_VIOLATION", g.ThermalViolation, 1)
			}
		}
	}

	return fakecluster.PromVector(now, ss...)
}

func (e *simPromExporter) answerGPUTimestamp(now time.Time) string {
	ts := strconv.FormatInt(now.Unix(), 10)
	ss := make([]fakecluster.PromSample, 0, len(e.gpus))
	for i := range e.gpus {
		g := &e.gpus[i]
		h := g.holders()[0]
		ss = append(ss, fakecluster.PromSample{
			Labels: e.gpuLabels(g, h, ""),
			Value:  ts,
		})
	}
	return fakecluster.PromVector(now, ss...)
}

func (e *simPromExporter) answerGPUWindow(now time.Time, isMax bool) string {
	var ss []fakecluster.PromSample
	for i := range e.gpus {
		g := &e.gpus[i]
		if g.WindowCount <= 0 {
			continue
		}
		v := strconv.Itoa(g.WindowCount)
		if isMax {
			v = strconv.FormatFloat(g.WindowMax, 'f', 1, 64)
		}
		h := g.holders()[0]
		ss = append(ss, fakecluster.PromSample{
			Labels: e.gpuLabels(g, h, ""),
			Value:  v,
		})
	}
	return fakecluster.PromVector(now, ss...)
}

func (e *simPromExporter) answerVLLM(now time.Time, q string) string {
	if len(e.vllm) == 0 {
		return fakecluster.PromVector(now)
	}
	nsFilter := matchSubgroup(nsFilterRX, q)
	modelFilter := matchSubgroup(modelFilterRX, q)

	var ss []fakecluster.PromSample
	for i := range e.vllm {
		v := &e.vllm[i]
		if nsFilter != "" && v.Namespace != nsFilter {
			continue
		}
		if modelFilter != "" && v.ModelName != modelFilter {
			continue
		}
		w := e.wave(now, float64(i)*2.1)
		lbl := map[string]string{
			"namespace":  v.Namespace,
			"model_name": v.ModelName,
		}
		var val float64
		switch {
		case strings.Contains(q, "vllm:gpu_cache_usage_perc"):
			lbl["pod"] = v.Pod
			val = clamp(v.KVCacheUsage+w*0.02, 0.01, 0.99)
		case strings.Contains(q, "vllm:num_requests_waiting"):
			lbl["pod"] = v.Pod
			val = math.Round(max(v.WaitingQueue+w*2.0, 0))
		case strings.Contains(q, "vllm:num_preemptions_total"):
			lbl["pod"] = v.Pod
			val = max(v.PreemptionsRate+w*0.02, 0)
		case strings.Contains(q, "vllm:time_to_first_token_seconds_bucket"):
			val = max(v.TTFTP99+w*0.015, 0.01)
		case strings.Contains(q, "vllm:time_per_output_token_seconds_bucket"):
			val = max(v.TPOTP99+w*0.002, 0.005)
		case strings.Contains(q, "vllm:generation_tokens_total"):
			val = max(v.GenTokensPerSec+w*35.0, 10)
		default:
			continue
		}
		ss = append(ss, fakecluster.PromSample{
			Labels: lbl,
			Value:  strconv.FormatFloat(val, 'f', 3, 64),
		})
	}
	return fakecluster.PromVector(now, ss...)
}

func matchSubgroup(rx *regexp.Regexp, s string) string {
	m := rx.FindStringSubmatch(s)
	if len(m) < 2 {
		return ""
	}
	return m[1]
}

func clamp(v, lo, hi float64) float64 {
	return max(lo, min(hi, v))
}

func makeNamespace(name string) *unstructured.Unstructured {
	ns := fakecluster.NewObject("v1", "Namespace", "", name)
	ns.SetCreationTimestamp(metav1.NewTime(time.Now().Add(-72 * time.Hour)))
	ns.Object["status"] = map[string]any{"phase": "Active"}
	return ns
}

func makeGPUNode(name string, labels map[string]string) *unstructured.Unstructured {
	n := fakecluster.GPUNode(name, gpusPerNode)
	n.SetLabels(labels)
	n.SetCreationTimestamp(metav1.NewTime(time.Now().Add(-72 * time.Hour)))
	status, _ := n.Object[fieldStatus].(map[string]any)
	if capMap, ok := status["capacity"].(map[string]any); ok {
		capMap["cpu"] = "96"
		capMap["memory"] = "1024Gi"
	}
	if allocMap, ok := status["allocatable"].(map[string]any); ok {
		allocMap["cpu"] = "94"
		allocMap["memory"] = "1000Gi"
	}
	status["conditions"] = []any{
		map[string]any{fieldType: "Ready", fieldStatus: condTrue},
	}
	return n
}

func makeGPUPod(ns, name, node, image string, gpus int, started time.Time) *unstructured.Unstructured {
	p := fakecluster.GPUPod(ns, name, node, gpus, started)
	p.SetCreationTimestamp(metav1.NewTime(started))
	if spec, ok := p.Object["spec"].(map[string]any); ok {
		if cc, ok := spec["containers"].([]any); ok && len(cc) > 0 {
			if c0, ok := cc[0].(map[string]any); ok {
				c0["image"] = image
			}
		}
	}
	if status, ok := p.Object[fieldStatus].(map[string]any); ok {
		status["conditions"] = []any{
			map[string]any{fieldType: "Ready", fieldStatus: condTrue},
			map[string]any{fieldType: "PodScheduled", fieldStatus: condTrue},
		}
		status["containerStatuses"] = []any{
			map[string]any{
				"name":         "main",
				"image":        image,
				"ready":        true,
				"restartCount": int64(0),
				"state": map[string]any{
					"running": map[string]any{"startedAt": started.UTC().Format(time.RFC3339)},
				},
			},
		}
	}
	return p
}

func seedNVL72East(c *fakecluster.Cluster, started time.Time) {
	c.EnableMetricsServer()
	c.Add(
		makeNamespace(nsDefault),
		makeNamespace(nsInference),
		makeNamespace(promNS),
	)

	nodeLabels := map[string]string{
		"nvidia.com/gpu.clique":   "nvl72-rack-01",
		labelGPUProduct:           "NVIDIA-GB200",
		labelTopoZone:             "us-east-1a",
		"node.kubernetes.io/role": "gpu-worker",
		"nvidia.com/gpu.present":  "true",
	}
	c.Add(
		makeGPUNode(nodeGB200East01, nodeLabels),
		makeGPUNode(nodeGB200East02, nodeLabels),
		makeGPUPod(nsInference, podVLLMLlama0, nodeGB200East01, imgVLLM, 4, started.Add(-4*time.Hour)),
		makeGPUPod(nsInference, podVLLMLlama1, nodeGB200East02, imgVLLM, 4, started.Add(-4*time.Hour)),
	)
	c.SetNodeMetrics(nodeGB200East01, 24000, 180<<30)
	c.SetNodeMetrics(nodeGB200East02, 21000, 175<<30)

	exp := &simPromExporter{
		started: started,
		gpus: []simGPU{
			// gb200-east-01: 4 compute-bound healthy GB200 GPUs (SM~89%, Tensor~76%, DRAM~68%, NVLink~310 GB/s)
			{
				Node: nodeGB200East01, UUID: "GPU-nvl72-e1-0", Index: "0", Model: modelGB200,
				Util: 91, MemUsedMiB: 172000, MemFreeMiB: 24608, Temp: 68, Power: 620,
				Namespace: nsInference, Pod: podVLLMLlama0, WindowMax: 94, WindowCount: 40,
				HasProf: true, SMActive: 0.89, TensorActive: 0.76, DRAMActive: 0.68,
				NVLinkRxGBs: 310, NVLinkTxGBs: 304, PCIeRxGBs: 12.4, PCIeTxGBs: 11.8, Jitter: true,
			},
			{
				Node: nodeGB200East01, UUID: "GPU-nvl72-e1-1", Index: "1", Model: modelGB200,
				Util: 89, MemUsedMiB: 171200, MemFreeMiB: 25408, Temp: 67, Power: 610,
				Namespace: nsInference, Pod: podVLLMLlama0, WindowMax: 92, WindowCount: 40,
				HasProf: true, SMActive: 0.88, TensorActive: 0.75, DRAMActive: 0.67,
				NVLinkRxGBs: 306, NVLinkTxGBs: 298, PCIeRxGBs: 11.9, PCIeTxGBs: 11.2, Jitter: true,
			},
			{
				Node: nodeGB200East01, UUID: "GPU-nvl72-e1-2", Index: "2", Model: modelGB200,
				Util: 92, MemUsedMiB: 173500, MemFreeMiB: 23108, Temp: 69, Power: 632,
				Namespace: nsInference, Pod: podVLLMLlama0, WindowMax: 95, WindowCount: 40,
				HasProf: true, SMActive: 0.91, TensorActive: 0.78, DRAMActive: 0.70,
				NVLinkRxGBs: 316, NVLinkTxGBs: 310, PCIeRxGBs: 13.1, PCIeTxGBs: 12.5, Jitter: true,
			},
			{
				Node: nodeGB200East01, UUID: "GPU-nvl72-e1-3", Index: "3", Model: modelGB200,
				Util: 88, MemUsedMiB: 170800, MemFreeMiB: 25808, Temp: 66, Power: 605,
				Namespace: nsInference, Pod: podVLLMLlama0, WindowMax: 91, WindowCount: 40,
				HasProf: true, SMActive: 0.87, TensorActive: 0.74, DRAMActive: 0.66,
				NVLinkRxGBs: 304, NVLinkTxGBs: 296, PCIeRxGBs: 11.5, PCIeTxGBs: 10.9, Jitter: true,
			},
			// gb200-east-02: 2 compute-bound healthy, 1 straggler (SM=12%), 1 XID:79 hardware fault
			{
				Node: nodeGB200East02, UUID: "GPU-nvl72-e2-0", Index: "0", Model: modelGB200,
				Util: 90, MemUsedMiB: 171800, MemFreeMiB: 24808, Temp: 68, Power: 618,
				Namespace: nsInference, Pod: podVLLMLlama1, WindowMax: 93, WindowCount: 40,
				HasProf: true, SMActive: 0.89, TensorActive: 0.76, DRAMActive: 0.68,
				NVLinkRxGBs: 311, NVLinkTxGBs: 305, PCIeRxGBs: 12.2, PCIeTxGBs: 11.6, Jitter: true,
			},
			{
				Node: nodeGB200East02, UUID: "GPU-nvl72-e2-1", Index: "1", Model: modelGB200,
				Util: 91, MemUsedMiB: 172400, MemFreeMiB: 24208, Temp: 68, Power: 622,
				Namespace: nsInference, Pod: podVLLMLlama1, WindowMax: 94, WindowCount: 40,
				HasProf: true, SMActive: 0.90, TensorActive: 0.77, DRAMActive: 0.69,
				NVLinkRxGBs: 314, NVLinkTxGBs: 308, PCIeRxGBs: 12.6, PCIeTxGBs: 12.0, Jitter: true,
			},
			{
				Node: nodeGB200East02, UUID: "GPU-nvl72-e2-2", Index: "2", Model: modelGB200,
				Util: 12, MemUsedMiB: 168000, MemFreeMiB: 28608, Temp: 51, Power: 280,
				Namespace: nsInference, Pod: podVLLMLlama1, WindowMax: 14, WindowCount: 40,
				HasProf: true, SMActive: 0.12, TensorActive: 0.08, DRAMActive: 0.15,
				NVLinkRxGBs: 24, NVLinkTxGBs: 22, PCIeRxGBs: 3.2, PCIeTxGBs: 2.8, Jitter: false,
			},
			{
				Node: nodeGB200East02, UUID: "GPU-nvl72-e2-3", Index: "3", Model: modelGB200,
				Util: 89, MemUsedMiB: 171000, MemFreeMiB: 25608, Temp: 74, Power: 615,
				Namespace: nsInference, Pod: podVLLMLlama1, WindowMax: 92, WindowCount: 40,
				XIDError: 79, HasProf: true, SMActive: 0.84, TensorActive: 0.71, DRAMActive: 0.64,
				NVLinkRxGBs: 280, NVLinkTxGBs: 274, PCIeRxGBs: 10.8, PCIeTxGBs: 10.2, Jitter: true,
			},
		},
		vllm: []simVLLM{
			{
				Namespace:       nsInference,
				ModelName:       "meta-llama/Llama-3.3-70B-Instruct",
				Pod:             podVLLMLlama0,
				KVCacheUsage:    0.74,
				WaitingQueue:    8,
				PreemptionsRate: 0.12,
				TTFTP99:         0.31,
				TPOTP99:         0.028,
				GenTokensPerSec: 2150.0,
			},
		},
	}
	c.SetPrometheus(promNS, promSvc, exp.Answer)
}

func seedGKEInferWest(c *fakecluster.Cluster, started time.Time) {
	c.EnableMetricsServer()
	c.Add(
		makeNamespace(nsDefault),
		makeNamespace(nsInference),
		makeNamespace(nsMLDev),
		makeNamespace(promNS),
	)

	nodeLabels := map[string]string{
		"cloud.google.com/gce-topology-block": "blk-14",
		"cloud.google.com/gke-nodepool":       "h100-infer",
		"cloud.google.com/gke-accelerator":    "nvidia-h100-80gb",
		labelGPUProduct:                       "NVIDIA-H100-80GB-HBM3",
		labelTopoZone:                         "us-west1-a",
	}
	c.Add(
		makeGPUNode(nodeH100West01, nodeLabels),
		makeGPUNode(nodeH100West02, nodeLabels),
		makeGPUPod(nsInference, podVLLMLlamaWest0, nodeH100West01, imgVLLM, 4, started.Add(-6*time.Hour)),
		makeGPUPod(nsInference, "embed-worker-2", nodeH100West01, "ghcr.io/huggingface/text-embeddings-inference:1.6", 1, started.Add(-4*time.Hour)),
		makeGPUPod(nsMLDev, "eval-runner-9", nodeH100West01, "nvcr.io/nvidia/pytorch:25.01-py3", 1, started.Add(-2*time.Hour)),
		makeGPUPod(nsInference, podVLLMQwen0, nodeH100West02, imgVLLM, 2, started.Add(-5*time.Hour)),
		makeGPUPod(nsMLDev, "dev-notebook-0", nodeH100West02, "jupyter/datascience-notebook:latest", 1, started.Add(-3*time.Hour)),
	)
	c.SetNodeMetrics(nodeH100West01, 19000, 140<<30)
	c.SetNodeMetrics(nodeH100West02, 11000, 92<<30)

	exp := &simPromExporter{
		started: started,
		gpus: []simGPU{
			// h100-west-01: GPU 0 is a 3-pod time-sliced H100 (vllm-llama-70b-west-0 + embed-worker-2 + eval-runner-9);
			// GPUs 0-3 are memory-BW-bound LLM decode GPUs (SM~38%, Tensor~28%, DRAM~86%).
			{
				Node: nodeH100West01, UUID: "GPU-gke-w1-0", Index: "0", Model: modelH100,
				Util: 84, MemUsedMiB: 75400, MemFreeMiB: 6520, Temp: 67, Power: 548,
				Namespace: nsInference, Pod: podVLLMLlamaWest0,
				ExtraPods: []simPodRef{
					{Namespace: nsInference, Pod: "embed-worker-2"},
					{Namespace: nsMLDev, Pod: "eval-runner-9"},
				},
				WindowMax: 89, WindowCount: 40,
				HasProf: true, SMActive: 0.39, TensorActive: 0.29, DRAMActive: 0.87,
				NVLinkRxGBs: 96, NVLinkTxGBs: 91, PCIeRxGBs: 7.4, PCIeTxGBs: 6.8, Jitter: true,
			},
			{
				Node: nodeH100West01, UUID: "GPU-gke-w1-1", Index: "1", Model: modelH100,
				Util: 80, MemUsedMiB: 72800, MemFreeMiB: 9120, Temp: 65, Power: 530,
				Namespace: nsInference, Pod: podVLLMLlamaWest0, WindowMax: 86, WindowCount: 40,
				HasProf: true, SMActive: 0.38, TensorActive: 0.28, DRAMActive: 0.86,
				NVLinkRxGBs: 92, NVLinkTxGBs: 88, PCIeRxGBs: 6.4, PCIeTxGBs: 5.8, Jitter: true,
			},
			{
				Node: nodeH100West01, UUID: "GPU-gke-w1-2", Index: "2", Model: modelH100,
				Util: 83, MemUsedMiB: 74100, MemFreeMiB: 7820, Temp: 67, Power: 542,
				Namespace: nsInference, Pod: podVLLMLlamaWest0, WindowMax: 88, WindowCount: 40,
				HasProf: true, SMActive: 0.37, TensorActive: 0.27, DRAMActive: 0.85,
				NVLinkRxGBs: 90, NVLinkTxGBs: 86, PCIeRxGBs: 6.1, PCIeTxGBs: 5.5, Jitter: true,
			},
			{
				Node: nodeH100West01, UUID: "GPU-gke-w1-3", Index: "3", Model: modelH100,
				Util: 79, MemUsedMiB: 72500, MemFreeMiB: 9420, Temp: 64, Power: 525,
				Namespace: nsInference, Pod: podVLLMLlamaWest0, WindowMax: 85, WindowCount: 40,
				HasProf: true, SMActive: 0.38, TensorActive: 0.28, DRAMActive: 0.86,
				NVLinkRxGBs: 91, NVLinkTxGBs: 87, PCIeRxGBs: 6.2, PCIeTxGBs: 5.6, Jitter: true,
			},
			// h100-west-02: GPU 0 memory-BW-bound decode, GPU 1 kernel-launch/small-batch-bound (GPU_UTIL=82%, SM=16%, DRAM=14%),
			// GPU 2 Zombie (dev-notebook-0, 0% for 3h), GPU 3 unallocated free.
			{
				Node: nodeH100West02, UUID: "GPU-gke-w2-0", Index: "0", Model: modelH100,
				Util: 78, MemUsedMiB: 64000, MemFreeMiB: 17920, Temp: 63, Power: 495,
				Namespace: nsInference, Pod: podVLLMQwen0, WindowMax: 83, WindowCount: 40,
				HasProf: true, SMActive: 0.36, TensorActive: 0.26, DRAMActive: 0.84,
				NVLinkRxGBs: 68, NVLinkTxGBs: 64, PCIeRxGBs: 5.1, PCIeTxGBs: 4.7, Jitter: true,
			},
			{
				Node: nodeH100West02, UUID: "GPU-gke-w2-1", Index: "1", Model: modelH100,
				Util: 82, MemUsedMiB: 31200, MemFreeMiB: 50720, Temp: 58, Power: 310,
				Namespace: nsInference, Pod: podVLLMQwen0, WindowMax: 85, WindowCount: 40,
				HasProf: true, SMActive: 0.16, TensorActive: 0.09, DRAMActive: 0.14,
				NVLinkRxGBs: 12, NVLinkTxGBs: 11, PCIeRxGBs: 18.4, PCIeTxGBs: 16.2, Jitter: false,
			},
			{
				Node: nodeH100West02, UUID: "GPU-gke-w2-2", Index: "2", Model: modelH100,
				Util: 0, MemUsedMiB: 512, MemFreeMiB: 81408, Temp: 34, Power: 52,
				Namespace: nsMLDev, Pod: "dev-notebook-0", WindowMax: 0, WindowCount: 40,
				HasProf: true, Jitter: false,
			},
			{
				Node: nodeH100West02, UUID: "GPU-gke-w2-3", Index: "3", Model: modelH100,
				Util: 0, MemUsedMiB: 0, MemFreeMiB: 81920, Temp: 31, Power: 45,
				WindowMax: 0, WindowCount: 40, HasProf: true, Jitter: false,
			},
		},
		vllm: []simVLLM{
			{
				Namespace:       nsInference,
				ModelName:       "meta-llama/Llama-3.3-70B-Instruct",
				Pod:             podVLLMLlamaWest0,
				KVCacheUsage:    0.81,
				WaitingQueue:    14,
				PreemptionsRate: 0.35,
				TTFTP99:         0.48,
				TPOTP99:         0.042,
				GenTokensPerSec: 1420.5,
			},
			{
				Namespace:       nsInference,
				ModelName:       "Qwen/Qwen2.5-32B-Instruct",
				Pod:             podVLLMQwen0,
				KVCacheUsage:    0.42,
				WaitingQueue:    2,
				PreemptionsRate: 0.02,
				TTFTP99:         0.19,
				TPOTP99:         0.024,
				GenTokensPerSec: 890.2,
			},
		},
	}
	c.SetPrometheus(promNS, promSvc, exp.Answer)
}

func seedEKSTrainEU(c *fakecluster.Cluster, started time.Time) {
	c.EnableMetricsServer()
	c.Add(
		makeNamespace(nsDefault),
		makeNamespace(nsTraining),
		makeNamespace(promNS),
	)

	nodeLabels := map[string]string{
		"topology.k8s.aws/ultraserver-id":  "us-eu-02",
		labelGPUProduct:                    "NVIDIA-H200-SXM5-141GB",
		labelTopoZone:                      "eu-central-1a",
		"node.kubernetes.io/instance-type": "p5en.48xlarge",
	}
	c.Add(
		makeGPUNode(nodeH200EU01, nodeLabels),
		makeGPUPod(nsTraining, podPyTorchFSDP0, nodeH200EU01, "nvcr.io/nvidia/pytorch:25.01-py3", 4, started.Add(-5*time.Hour)),
	)
	c.SetNodeMetrics(nodeH200EU01, 32000, 220<<30)

	exp := &simPromExporter{
		started: started,
		gpus: []simGPU{
			// h200-eu-01: 3 compute-bound FSDP training GPUs, 1 thermal-throttled GPU (87°C, DCGM_FI_DEV_THERMAL_VIOLATION)
			{
				Node: nodeH200EU01, UUID: "GPU-eks-eu1-0", Index: "0", Model: modelH200,
				Util: 95, MemUsedMiB: 132000, MemFreeMiB: 12384, Temp: 72, Power: 660,
				Namespace: nsTraining, Pod: podPyTorchFSDP0, WindowMax: 98, WindowCount: 40,
				HasProf: true, SMActive: 0.92, TensorActive: 0.84, DRAMActive: 0.72,
				NVLinkRxGBs: 248, NVLinkTxGBs: 244, PCIeRxGBs: 14.2, PCIeTxGBs: 13.8, Jitter: true,
			},
			{
				Node: nodeH200EU01, UUID: "GPU-eks-eu1-1", Index: "1", Model: modelH200,
				Util: 96, MemUsedMiB: 133200, MemFreeMiB: 11184, Temp: 74, Power: 670,
				Namespace: nsTraining, Pod: podPyTorchFSDP0, WindowMax: 99, WindowCount: 40,
				HasProf: true, SMActive: 0.93, TensorActive: 0.85, DRAMActive: 0.74,
				NVLinkRxGBs: 254, NVLinkTxGBs: 250, PCIeRxGBs: 14.8, PCIeTxGBs: 14.1, Jitter: true,
			},
			{
				Node: nodeH200EU01, UUID: "GPU-eks-eu1-2", Index: "2", Model: modelH200,
				Util: 94, MemUsedMiB: 131500, MemFreeMiB: 12884, Temp: 73, Power: 655,
				Namespace: nsTraining, Pod: podPyTorchFSDP0, WindowMax: 97, WindowCount: 40,
				HasProf: true, SMActive: 0.91, TensorActive: 0.83, DRAMActive: 0.71,
				NVLinkRxGBs: 245, NVLinkTxGBs: 241, PCIeRxGBs: 13.9, PCIeTxGBs: 13.4, Jitter: true,
			},
			{
				Node: nodeH200EU01, UUID: "GPU-eks-eu1-3", Index: "3", Model: modelH200,
				Util: 82, MemUsedMiB: 130800, MemFreeMiB: 13584, Temp: 87, Power: 590,
				Namespace: nsTraining, Pod: podPyTorchFSDP0, WindowMax: 95, WindowCount: 40,
				ThermalViolation: 142500, HasProf: true, SMActive: 0.74, TensorActive: 0.65, DRAMActive: 0.61,
				NVLinkRxGBs: 192, NVLinkTxGBs: 188, PCIeRxGBs: 11.2, PCIeTxGBs: 10.6, Jitter: true,
			},
		},
	}
	c.SetPrometheus(promNS, promSvc, exp.Answer)
}

func promProxyURL(c *fakecluster.Cluster) string {
	return c.URL() + "/api/v1/namespaces/" + promNS + "/services/" + promSvc + "/proxy"
}

func writeKubeconfig(path string, clusters []*fakecluster.Cluster) error {
	cfg := api.NewConfig()
	cfg.AuthInfos["sim-user"] = &api.AuthInfo{Token: "sim-token"}
	for _, c := range clusters {
		cfg.Clusters[c.Name()] = &api.Cluster{Server: c.URL()}
		cfg.Contexts[c.Name()] = &api.Context{
			Cluster:   c.Name(),
			AuthInfo:  "sim-user",
			Namespace: nsDefault,
		}
		if cfg.CurrentContext == "" {
			cfg.CurrentContext = c.Name()
		}
	}
	return clientcmd.WriteToFile(*cfg, path)
}

func writeK9sConfig(path string, clusters []*fakecluster.Cluster) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}

	var b strings.Builder
	b.WriteString("k9s:\n")
	b.WriteString("  skipLatestRevCheck: true\n")
	b.WriteString("  refreshRate: 2\n")
	b.WriteString("  fleets:\n")
	b.WriteString("    gpu-sim:\n")
	b.WriteString("      contexts:\n")
	for _, c := range clusters {
		fmt.Fprintf(&b, "        - %s\n", c.Name())
	}
	b.WriteString("      colors:\n")
	b.WriteString("        nvl72-east: aqua\n")
	b.WriteString("        gke-infer-west: green\n")
	b.WriteString("        eks-train-eu: yellow\n")
	b.WriteString("  metrics:\n")
	b.WriteString("    sources:\n")
	for _, c := range clusters {
		fmt.Fprintf(&b, "      prom-%s:\n", c.Name())
		b.WriteString("        type: prometheus\n")
		fmt.Fprintf(&b, "        url: %s\n", promProxyURL(c))
		b.WriteString("        ttl: 2s\n")
	}
	b.WriteString("    contexts:\n")
	for _, c := range clusters {
		fmt.Fprintf(&b, "      %s:\n", c.Name())
		fmt.Fprintf(&b, "        source: prom-%s\n", c.Name())
	}

	return os.WriteFile(path, []byte(b.String()), 0o600)
}

func printBanner(kubeconfigPath, k9sConfigDir string, clusters []*fakecluster.Cluster) {
	fmt.Println("================================================================================")
	fmt.Println("  K9s Multi-Cluster GPU + vLLM Simulator (live)")
	fmt.Println("================================================================================")
	fmt.Println()
	fmt.Println("Clusters (DCGM profiling metrics enabled):")
	fmt.Printf("  1. %-16s  clique:nvl72-rack-01   8x GB200  [Compute-bound + XID:79 + 12%% straggler]\n", "nvl72-east")
	fmt.Printf("  2. %-16s  block:blk-14           8x H100   [Mem-BW decode + 3-pod TS + Kernel-bound + Zombie]\n", "gke-infer-west")
	fmt.Printf("  3. %-16s  ultraserver:us-eu-02   4x H200   [FSDP compute-bound + 87°C THERMAL throttle]\n", "eks-train-eu")
	fmt.Println()
	fmt.Println("Prometheus URLs:")
	for _, c := range clusters {
		fmt.Printf("  %-16s  %s\n", c.Name(), promProxyURL(c))
	}
	fmt.Println()
	fmt.Println("Launch k9s in another terminal:")
	fmt.Printf("  KUBECONFIG=%s K9S_CONFIG_DIR=%s ./execs/k9s --fleet gpu-sim -c gpu\n", kubeconfigPath, k9sConfigDir)
	fmt.Println()
	fmt.Println("Try inside k9s:")
	fmt.Println("  Enter     Open GPU Detail View (try it on the 3-pod time-sliced H100 on h100-west-01!)")
	fmt.Println("  Shift-T   Cycle Devices -> Nodes -> Topology Domains")
	fmt.Println("  Shift-I   Filter idle / zombie GPUs")
	fmt.Println("  Ctrl-X    Ask AI agent (gpu_summary / inference_metrics)")
	fmt.Println()
	fmt.Println("Press Ctrl-C to stop the simulator and clean up /tmp/k9s-gpu-sim.")
	fmt.Println("================================================================================")
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "gpu-sim: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	if err := os.RemoveAll(simDir); err != nil {
		return fmt.Errorf("unable to reset %s: %w", simDir, err)
	}
	if err := os.MkdirAll(simDir, 0o750); err != nil {
		return fmt.Errorf("unable to create %s: %w", simDir, err)
	}

	tb := &simTB{dir: simDir}
	defer func() {
		tb.runCleanups()
		_ = os.RemoveAll(simDir)
	}()

	started := time.Now()

	nvl72 := fakecluster.New(tb, fakecluster.Options{Name: "nvl72-east"})
	seedNVL72East(nvl72, started)

	gke := fakecluster.New(tb, fakecluster.Options{Name: "gke-infer-west"})
	seedGKEInferWest(gke, started)

	eks := fakecluster.New(tb, fakecluster.Options{Name: "eks-train-eu"})
	seedEKSTrainEU(eks, started)

	clusters := []*fakecluster.Cluster{nvl72, gke, eks}

	kubeconfigPath := filepath.Join(simDir, "kubeconfig")
	if err := writeKubeconfig(kubeconfigPath, clusters); err != nil {
		return fmt.Errorf("unable to write kubeconfig: %w", err)
	}

	k9sConfigDir := filepath.Join(simDir, "k9s")
	k9sConfigPath := filepath.Join(k9sConfigDir, "config.yaml")
	if err := writeK9sConfig(k9sConfigPath, clusters); err != nil {
		return fmt.Errorf("unable to write k9s config: %w", err)
	}

	printBanner(kubeconfigPath, k9sConfigDir, clusters)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	fmt.Println("\nShutting down gpu-sim and cleaning up", simDir, "...")
	return nil
}
