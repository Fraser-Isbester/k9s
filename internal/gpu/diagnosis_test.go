// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package gpu_test

import (
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/gpu"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestXIDDescription(t *testing.T) {
	assert.Empty(t, gpu.XIDDescription(0))
	assert.Empty(t, gpu.XIDDescription(-1))

	known := []struct {
		code int
		sub  string
	}{
		{31, "page fault"},
		{48, "Double-bit ECC"},
		{63, "retirement"},
		{64, "remapper"},
		{74, "NVLink"},
		{79, "fallen off the bus"},
		{92, "single-bit ECC"},
		{94, "Contained ECC"},
		{95, "Uncontained ECC"},
		{119, "GSP RPC timeout"},
	}
	for _, tc := range known {
		desc := gpu.XIDDescription(tc.code)
		assert.Contains(t, desc, tc.sub, "XID %d", tc.code)
	}

	assert.Equal(t, "XID 999 hardware error", gpu.XIDDescription(999))
}

func TestDiagnose(t *testing.T) {
	assert.Empty(t, gpu.Diagnose(nil))

	cases := []struct {
		name string
		dev  gpu.Device
		want string
	}{
		{
			name: "hardware fault XID",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{XIDError: 79, Faults: []string{"XID:79"}},
				Pod:       "ml/vllm-0",
			},
			want: "Hardware fault: XID 79 — GPU has fallen off the bus",
		},
		{
			name: "hardware fault ECC DBE",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{ECCDBE: 2, Faults: []string{"ECC:DBE"}},
				Pod:       "ml/train-0",
			},
			want: "Hardware fault: 2 uncorrectable ECC DBE error(s)",
		},
		{
			name: "hardware fault NVLink",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{NVLinkReplayErr: 5, Faults: []string{"NVLINK"}},
				Pod:       "ml/train-0",
			},
			want: "Hardware fault: NVLink interconnect errors detected",
		},
		{
			name: "hardware fault thermal throttle",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{ThermalViolation: 1, Faults: []string{"THROTTLE"}},
				Pod:       "ml/train-0",
			},
			want: "Hardware fault: thermal throttling active",
		},
		{
			name: "hardware fault power throttle",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{PowerViolation: 1, Faults: []string{"THROTTLE"}},
				Pod:       "ml/train-0",
			},
			want: "Hardware fault: power throttling active",
		},
		{
			name: "zombie GPU",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{Have: client.GPUUtil, Util: 0},
				Pod:       "ml-dev/dev-notebook-0",
				Pods:      []string{"ml-dev/dev-notebook-0"},
				IsZombie:  true,
			},
			want: "Zombie GPU",
		},
		{
			name: "domain straggler",
			dev: gpu.Device{
				GPUDevice:   client.GPUDevice{Have: client.GPUUtil | client.GPUSMActive, Util: 12, SMActive: 12},
				Pod:         "ml/vllm-0",
				Pods:        []string{"ml/vllm-0"},
				IsStraggler: true,
			},
			want: "Domain straggler",
		},
		{
			name: "unallocated idle",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{Have: client.GPUUtil, Util: 0},
			},
			want: "Idle: unallocated",
		},
		{
			name: "compute-bound healthy via SM",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{
					Have:         client.GPUUtil | client.GPUSMActive | client.GPUTensorActive | client.GPUDRAMActive,
					Util:         95,
					SMActive:     89,
					TensorActive: 76,
					DRAMActive:   68,
				},
				Pod:  "ml/vllm-0",
				Pods: []string{"ml/vllm-0"},
			},
			want: "Compute-bound (healthy)",
		},
		{
			name: "compute-bound healthy via Tensor",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{
					Have:         client.GPUTensorActive | client.GPUSMActive,
					SMActive:     65,
					TensorActive: 64,
				},
				Pod:  "ml/train-0",
				Pods: []string{"ml/train-0"},
			},
			want: "Compute-bound (healthy)",
		},
		{
			name: "memory-BW bound decode",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{
					Have:         client.GPUUtil | client.GPUSMActive | client.GPUTensorActive | client.GPUDRAMActive,
					Util:         78,
					SMActive:     38,
					TensorActive: 28,
					DRAMActive:   86,
				},
				Pod:  "infer/vllm-decode-0",
				Pods: []string{"infer/vllm-decode-0"},
			},
			want: "Memory-BW bound (decode)",
		},
		{
			name: "kernel-launch small-batch bound",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{
					Have:       client.GPUUtil | client.GPUSMActive | client.GPUDRAMActive,
					Util:       82,
					SMActive:   16,
					DRAMActive: 14,
				},
				Pod:  "infer/embed-0",
				Pods: []string{"infer/embed-0"},
			},
			want: "Kernel-launch / small-batch bound",
		},
		{
			name: "allocated minimal activity idle",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{
					Have:     client.GPUUtil | client.GPUSMActive,
					Util:     2,
					SMActive: 1.5,
				},
				Pod:  "ml/warmup-0",
				Pods: []string{"ml/warmup-0"},
			},
			want: "Idle: minimal GPU activity",
		},
		{
			name: "active coarse fallback",
			dev: gpu.Device{
				GPUDevice: client.GPUDevice{
					Have: client.GPUUtil,
					Util: 45,
				},
				Pod:  "ml/job-0",
				Pods: []string{"ml/job-0"},
			},
			want: "Active: normal GPU execution",
		},
		{
			name: "active telemetry unavailable",
			dev: gpu.Device{
				Pod:       "ml/job-0",
				Pods:      []string{"ml/job-0"},
				AllocOnly: true,
			},
			want: "Active: telemetry unavailable",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := gpu.Diagnose(&tc.dev)
			assert.Contains(t, got, tc.want)
		})
	}
}

func TestJoinMultiPodSharingModes(t *testing.T) {
	nodes := []gpu.Node{
		{Name: "ts-node", GPUs: 1},
		{Name: "mps-node", GPUs: 1, Labels: map[string]string{"cloud.google.com/gke-gpu-sharing-strategy": "mps"}},
		{Name: "mig-node", GPUs: 1},
		{Name: "excl-node", GPUs: 2},
	}
	pods := []gpu.Pod{
		running("infer", "vllm-llama-70b-west-0", "ts-node", 1, 3*time.Hour),
		running("infer", "embed-worker-2", "ts-node", 1, 2*time.Hour),
		running("infer", "eval-runner-9", "ts-node", 1, 1*time.Hour),
		running("ml", "mps-a", "mps-node", 1, 2*time.Hour),
		running("ml", "mps-b", "mps-node", 1, 1*time.Hour),
		running("ml", "mig-pod", "mig-node", 1, time.Hour),
		running("ml", "solo-pod", "excl-node", 1, time.Hour),
	}

	tsDev := dev("ts-node", "0",
		holder("infer", "eval-runner-9"),
		holder("infer", "vllm-llama-70b-west-0"),
		holder("infer", "embed-worker-2"),
	)
	tsDev.Have |= client.GPUSMActive | client.GPUDRAMActive
	tsDev.Util, tsDev.MaxUtil = 80, 80
	tsDev.SMActive, tsDev.DRAMActive = 38, 86

	mpsDev := dev("mps-node", "0", holder("ml", "mps-b"), holder("ml", "mps-a"))
	mpsDev.Util, mpsDev.MaxUtil = 75, 75

	migDev := dev("mig-node", "0", holder("ml", "mig-pod"))
	migDev.Instance = "3"
	migDev.Util, migDev.MaxUtil = 60, 60

	exclDev := dev("excl-node", "0", holder("ml", "solo-pod"))
	exclDev.Have |= client.GPUSMActive | client.GPUTensorActive
	exclDev.Util, exclDev.MaxUtil = 90, 90
	exclDev.SMActive, exclDev.TensorActive = 88, 75

	freeDev := dev("excl-node", "1")
	freeDev.Util, freeDev.MaxUtil = 0, 0

	dd := gpu.Join([]client.GPUDevice{tsDev, mpsDev, migDev, exclDev, freeDev}, nodes, pods, spec, t0)
	require.Len(t, dd, 5)

	byKey := map[string]gpu.Device{}
	for _, d := range dd {
		byKey[d.Node+":"+d.Index] = d
	}

	gotTS := byKey["ts-node:0"]
	assert.Equal(t, gpu.SharingTimeSliced, gotTS.SharingMode)
	assert.Equal(t, "infer/vllm-llama-70b-west-0", gotTS.Pod)
	assert.Equal(t, 2, gotTS.Shared)
	assert.Equal(t, []string{"infer/vllm-llama-70b-west-0", "infer/embed-worker-2", "infer/eval-runner-9"}, gotTS.Pods)
	assert.Contains(t, gotTS.Diagnosis, "Memory-BW bound (decode)")

	gotMPS := byKey["mps-node:0"]
	assert.Equal(t, gpu.SharingMPS, gotMPS.SharingMode)
	assert.Equal(t, []string{"ml/mps-a", "ml/mps-b"}, gotMPS.Pods)

	gotMIG := byKey["mig-node:0"]
	assert.Equal(t, gpu.SharingMIG, gotMIG.SharingMode)
	assert.Equal(t, []string{"ml/mig-pod"}, gotMIG.Pods)

	gotExcl := byKey["excl-node:0"]
	assert.Equal(t, gpu.SharingExclusive, gotExcl.SharingMode)
	assert.Equal(t, []string{"ml/solo-pod"}, gotExcl.Pods)
	assert.Contains(t, gotExcl.Diagnosis, "Compute-bound (healthy)")

	gotFree := byKey["excl-node:1"]
	assert.Equal(t, gpu.SharingFree, gotFree.SharingMode)
	assert.Empty(t, gotFree.Pods)
	assert.Equal(t, "Idle: unallocated", gotFree.Diagnosis)
}
