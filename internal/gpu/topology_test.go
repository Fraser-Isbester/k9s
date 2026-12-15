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
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestDetectTopologyDomainPriorityAndProviders(t *testing.T) {
	cases := []struct {
		name        string
		labels      map[string]string
		allocatable map[string]int
		wantKind    gpu.TopologyKind
		wantID      string
		wantStr     string
		wantVendor  string
		wantAccel   string
	}{
		{
			name: "NVL72 clique beats all lower-priority labels",
			labels: map[string]string{
				"nvidia.com/gpu.clique":               "nvl72-a",
				"nvidia.com/imex-domain":              "imex-1",
				"cloud.google.com/gce-topology-block": "b12",
				"topology.k8s.aws/ultraserver-id":     "us-4",
				"topology.kubernetes.io/rack":         "rack-1",
				"cloud.google.com/gke-nodepool":       "h100-pool",
				"topology.kubernetes.io/zone":         "us-central1-a",
				"node.kubernetes.io/instance-type":    "a4-highgpu-8g",
				"nvidia.com/gpu.product":              "NVIDIA-GB200",
			},
			allocatable: map[string]int{"nvidia.com/gpu": 4},
			wantKind:    gpu.TopologyClique,
			wantID:      "nvl72-a",
			wantStr:     "clique:nvl72-a",
			wantVendor:  gpu.VendorNVIDIA,
			wantAccel:   "NVIDIA-GB200",
		},
		{
			name: "IMEX domain fallback for clique",
			labels: map[string]string{
				"nvidia.com/imex-domain": "imex-domain-07",
			},
			allocatable: map[string]int{"nvidia.com/gpu": 8},
			wantKind:    gpu.TopologyClique,
			wantID:      "imex-domain-07",
			wantStr:     "clique:imex-domain-07",
			wantVendor:  gpu.VendorNVIDIA,
		},
		{
			name: "GKE subblock beats block",
			labels: map[string]string{
				"cloud.google.com/gce-topology-subblock": "sb-03",
				"cloud.google.com/gce-topology-block":    "b-12",
				"cloud.google.com/gke-accelerator":       "nvidia-h100-mega-80gb",
			},
			allocatable: map[string]int{"nvidia.com/gpu": 8},
			wantKind:    gpu.TopologyBlock,
			wantID:      "sb-03",
			wantStr:     "block:sb-03",
			wantVendor:  gpu.VendorNVIDIA,
			wantAccel:   "nvidia-h100-mega-80gb",
		},
		{
			name: "GKE block when subblock absent",
			labels: map[string]string{
				"cloud.google.com/gce-topology-block":  "b-12",
				"cloud.google.com/gke-tpu-accelerator": "tpu-v5p-slice",
			},
			allocatable: map[string]int{"google.com/tpu": 4},
			wantKind:    gpu.TopologyBlock,
			wantID:      "b-12",
			wantStr:     "block:b-12",
			wantVendor:  gpu.VendorGoogle,
			wantAccel:   "tpu-v5p-slice",
		},
		{
			name: "AWS UltraServer",
			labels: map[string]string{
				"topology.k8s.aws/ultraserver-id":  "us-4",
				"eks.amazonaws.com/nodegroup":      "p5en-ng",
				"node.kubernetes.io/instance-type": "p5en.48xlarge",
			},
			allocatable: map[string]int{"nvidia.com/gpu": 8},
			wantKind:    gpu.TopologyUltraServer,
			wantID:      "us-4",
			wantStr:     "ultraserver:us-4",
			wantVendor:  gpu.VendorNVIDIA,
			wantAccel:   "p5en.48xlarge",
		},
		{
			name: "Generic rack / island",
			labels: map[string]string{
				"topology.kubernetes.io/rack": "rack-42",
				"karpenter.sh/nodepool":       "gpu-pool",
			},
			allocatable: map[string]int{"amd.com/gpu": 8},
			wantKind:    gpu.TopologyRack,
			wantID:      "rack-42",
			wantStr:     "rack:rack-42",
			wantVendor:  gpu.VendorAMD,
		},
		{
			name: "Generic topology.k8s.io/rack",
			labels: map[string]string{
				"topology.k8s.io/rack": "island-2",
				"habana.ai/gaudi.type": "gaudi3",
			},
			allocatable: map[string]int{"habana.ai/gaudi": 8},
			wantKind:    gpu.TopologyRack,
			wantID:      "island-2",
			wantStr:     "rack:island-2",
			wantVendor:  gpu.VendorHabana,
			wantAccel:   "gaudi3",
		},
		{
			name: "GKE nodepool",
			labels: map[string]string{
				"cloud.google.com/gke-nodepool": "h100-pool",
				"topology.kubernetes.io/zone":   "us-east4-a",
			},
			allocatable: map[string]int{"nvidia.com/gpu": 8},
			wantKind:    gpu.TopologyPool,
			wantID:      "h100-pool",
			wantStr:     "pool:h100-pool",
			wantVendor:  gpu.VendorNVIDIA,
		},
		{
			name: "Karpenter nodepool",
			labels: map[string]string{
				"karpenter.sh/nodepool": "gpu-spot",
			},
			allocatable: map[string]int{"nvidia.com/gpu": 4},
			wantKind:    gpu.TopologyPool,
			wantID:      "gpu-spot",
			wantStr:     "pool:gpu-spot",
			wantVendor:  gpu.VendorNVIDIA,
		},
		{
			name: "EKS nodegroup",
			labels: map[string]string{
				"eks.amazonaws.com/nodegroup": "a100-workers",
			},
			allocatable: map[string]int{"nvidia.com/gpu": 8},
			wantKind:    gpu.TopologyPool,
			wantID:      "a100-workers",
			wantStr:     "pool:a100-workers",
			wantVendor:  gpu.VendorNVIDIA,
		},
		{
			name: "AKS agentpool",
			labels: map[string]string{
				"kubernetes.azure.com/agentpool": "nc96ads",
			},
			allocatable: map[string]int{"nvidia.com/gpu": 4},
			wantKind:    gpu.TopologyPool,
			wantID:      "nc96ads",
			wantStr:     "pool:nc96ads",
			wantVendor:  gpu.VendorNVIDIA,
		},
		{
			name: "Zone + InstanceType fallback",
			labels: map[string]string{
				"topology.kubernetes.io/zone":      "us-west-2a",
				"node.kubernetes.io/instance-type": "p4d.24xlarge",
			},
			allocatable: map[string]int{"nvidia.com/gpu": 8},
			wantKind:    gpu.TopologyZone,
			wantID:      "us-west-2a/p4d.24xlarge",
			wantStr:     "zone:us-west-2a/p4d.24xlarge",
			wantVendor:  gpu.VendorNVIDIA,
			wantAccel:   "p4d.24xlarge",
		},
		{
			name:        "No labels yields unknown",
			labels:      nil,
			allocatable: nil,
			wantKind:    gpu.TopologyUnknown,
			wantID:      "",
			wantStr:     "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dom := gpu.DetectTopologyDomain(tc.labels, tc.allocatable)
			assert.Equal(t, tc.wantKind, dom.Kind)
			assert.Equal(t, tc.wantID, dom.ID)
			assert.Equal(t, tc.wantStr, dom.String())
			assert.Equal(t, tc.wantVendor, dom.Vendor)
			assert.Equal(t, tc.wantAccel, dom.Accelerator)
		})
	}
}

func TestMultiVendorResources(t *testing.T) {
	assert.Equal(t, gpu.VendorNVIDIA, gpu.VendorForResource("nvidia.com/gpu"))
	assert.Equal(t, gpu.VendorNVIDIA, gpu.VendorForResource("nvidia.com/gpu.shared"))
	assert.Equal(t, gpu.VendorAMD, gpu.VendorForResource("amd.com/gpu"))
	assert.Equal(t, gpu.VendorHabana, gpu.VendorForResource("habana.ai/gaudi"))
	assert.Equal(t, gpu.VendorGoogle, gpu.VendorForResource("google.com/tpu"))
	assert.Equal(t, gpu.VendorIntel, gpu.VendorForResource("gpu.intel.com/i915"))
	assert.Empty(t, gpu.VendorForResource("cpu"))
}

func TestDRAClaimAndDriverExtraction(t *testing.T) {
	claimName := "h100-exclusive-claim"
	tmplName := "gpu-claim-tmpl"
	po := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "ml",
			Name:      "train-dra",
			Annotations: map[string]string{
				"resource.k8s.io/resource-claim": "annot-claim-1, annot-claim-2",
				"dra.k8s.io/claim":               "h100-exclusive-claim",
			},
		},
		Spec: v1.PodSpec{
			ResourceClaims: []v1.PodResourceClaim{
				{Name: "gpu0", ResourceClaimName: &claimName},
				{Name: "gpu1", ResourceClaimTemplateName: &tmplName},
			},
		},
	}

	claims := gpu.ExtractPodDRAClaims(po)
	assert.Equal(t, []string{"annot-claim-1", "annot-claim-2", "gpu-claim-tmpl", "h100-exclusive-claim"}, claims)
	assert.Nil(t, gpu.ExtractPodDRAClaims(nil))
	assert.Equal(t, "gpu.nvidia.com", gpu.DetectNodeDRADriver(map[string]string{"resource.k8s.io/driver": "gpu.nvidia.com"}))
}

func TestHardwareFaultsAndZombieDetection(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	spec := &client.GPUSpec{IdleThreshold: 5, IdleWindow: 10 * time.Minute}

	devs := []client.GPUDevice{
		{
			Node: "n1", Index: "0", UUID: "GPU-faulty",
			Holders:          []client.GPUHolder{{Namespace: "ml", Pod: "train-0"}},
			Have:             client.GPUUtil | client.GPUTemp | client.GPUWindow | client.GPUXID | client.GPUECCDBE | client.GPUNVLinkErr | client.GPUThrottle,
			Util:             85,
			TempC:            88,
			XIDError:         79,
			ECCDBE:           2,
			NVLinkReplayErr:  14,
			ThermalViolation: 1,
			MaxUtil:          90,
			Samples:          20,
		},
		{
			Node: "n1", Index: "1", UUID: "GPU-zombie",
			Holders: []client.GPUHolder{{Namespace: "ml", Pod: "notebook-idle"}},
			Have:    client.GPUUtil | client.GPUWindow,
			Util:    0.5,
			MaxUtil: 1.2,
			Samples: 25,
		},
		{
			Node: "n1", Index: "2", UUID: "GPU-young",
			Holders: []client.GPUHolder{{Namespace: "ml", Pod: "job-starting"}},
			Have:    client.GPUUtil | client.GPUWindow,
			Util:    0,
			MaxUtil: 0,
			Samples: 10,
		},
		{
			Node: "n1", Index: "3", UUID: "GPU-free",
			Have:    client.GPUUtil | client.GPUWindow,
			Util:    0,
			MaxUtil: 0,
			Samples: 20,
		},
	}
	nodes := []gpu.Node{
		{
			Name: "n1",
			GPUs: 4,
			Labels: map[string]string{
				"nvidia.com/gpu.clique": "nvl72-prod",
			},
		},
	}
	pods := []gpu.Pod{
		{Namespace: "ml", Name: "train-0", Node: "n1", Phase: "Running", Started: now.Add(-time.Hour), GPUs: 1, ResourceClaims: []string{"claim-a"}},
		{Namespace: "ml", Name: "notebook-idle", Node: "n1", Phase: "Running", Started: now.Add(-30 * time.Minute), GPUs: 1},
		{Namespace: "ml", Name: "job-starting", Node: "n1", Phase: "Running", Started: now.Add(-2 * time.Minute), GPUs: 1},
	}

	got := gpu.Join(devs, nodes, pods, spec, now)
	require.Len(t, got, 4)

	// Device 0: hardware faults populated, not zombie, has DRA claim & topology.
	assert.Equal(t, []string{"XID:79", "ECC:DBE", "NVLINK", "THROTTLE"}, got[0].Faults)
	assert.False(t, got[0].IsZombie)
	assert.Equal(t, []string{"claim-a"}, got[0].ResourceClaims)
	assert.Equal(t, "clique:nvl72-prod", got[0].Topology.String())

	// Device 1: allocated to Running pod with near-zero util over full window -> Zombie.
	assert.Empty(t, got[1].Faults)
	assert.Equal(t, gpu.Idle, got[1].Idle)
	assert.True(t, got[1].IsZombie)

	// Device 2: pod started only 2m ago (<10m IdleWindow) -> IdleUnknown, not Zombie.
	assert.Equal(t, gpu.IdleUnknown, got[2].Idle)
	assert.False(t, got[2].IsZombie)

	// Device 3: unallocated -> NotIdle, not Zombie.
	assert.Equal(t, gpu.NotIdle, got[3].Idle)
	assert.False(t, got[3].IsZombie)
}

func TestMarkStragglersAndDomainSummary(t *testing.T) {
	clique := gpu.TopologyDomain{Kind: gpu.TopologyClique, ID: "nvl72-a", Vendor: gpu.VendorNVIDIA, Accelerator: "GB200"}
	block := gpu.TopologyDomain{Kind: gpu.TopologyBlock, ID: "b12", Vendor: gpu.VendorNVIDIA, Accelerator: "H100"}
	smallPool := gpu.TopologyDomain{Kind: gpu.TopologyPool, ID: "tiny-pool", Vendor: gpu.VendorAMD}

	devs := []gpu.Device{
		// Clique domain: 4 devices, one utilization straggler (15% vs ~94% peers).
		{GPUDevice: client.GPUDevice{Node: "n1", Index: "0", Have: client.GPUUtil, Util: 95}, NodeName: "n1", Pod: "ml/t0", Topology: clique},
		{GPUDevice: client.GPUDevice{Node: "n1", Index: "1", Have: client.GPUUtil, Util: 93}, NodeName: "n1", Pod: "ml/t1", Topology: clique},
		{GPUDevice: client.GPUDevice{Node: "n2", Index: "0", Have: client.GPUUtil, Util: 94}, NodeName: "n2", Pod: "ml/t2", Topology: clique},
		{GPUDevice: client.GPUDevice{Node: "n2", Index: "1", Have: client.GPUUtil, Util: 15}, NodeName: "n2", Pod: "ml/t3", Topology: clique, Idle: gpu.Idle, IsZombie: true},

		// Block domain: 3 devices with similar util, but 1 has hardware fault while peers are healthy.
		{GPUDevice: client.GPUDevice{Node: "g1", Index: "0", Have: client.GPUUtil, Util: 88}, NodeName: "g1", Pod: "ml/b0", Topology: block},
		{GPUDevice: client.GPUDevice{Node: "g1", Index: "1", Have: client.GPUUtil, Util: 87}, NodeName: "g1", Pod: "ml/b1", Topology: block},
		{GPUDevice: client.GPUDevice{Node: "g2", Index: "0", Have: client.GPUUtil, Util: 86, Faults: []string{"XID:48"}}, NodeName: "g2", Pod: "ml/b2", Topology: block},

		// Tiny pool: only 2 devices (<3 minimum) -> never flagged as straggler.
		{GPUDevice: client.GPUDevice{Node: "a1", Index: "0", Have: client.GPUUtil, Util: 95}, NodeName: "a1", Pod: "ml/a0", Topology: smallPool},
		{GPUDevice: client.GPUDevice{Node: "a1", Index: "1", Have: client.GPUUtil, Util: 5}, NodeName: "a1", Pod: "ml/a1", Topology: smallPool},
	}

	gpu.MarkStragglers(devs)

	// Clique: only index 3 (15% util) is flagged.
	assert.False(t, devs[0].IsStraggler)
	assert.False(t, devs[1].IsStraggler)
	assert.False(t, devs[2].IsStraggler)
	assert.True(t, devs[3].IsStraggler, "device >2σ below clique peer mean should be flagged")

	// Block: only index 6 (XID:48 fault while peers healthy) is flagged.
	assert.False(t, devs[4].IsStraggler)
	assert.False(t, devs[5].IsStraggler)
	assert.True(t, devs[6].IsStraggler, "faulted device among healthy peers should be flagged")

	// Tiny pool (<3 active devices): neither flagged.
	assert.False(t, devs[7].IsStraggler)
	assert.False(t, devs[8].IsStraggler)

	// DomainSummary aggregation (sorted by Key: block:b12, clique:nvl72-a, pool:tiny-pool).
	sums := gpu.SummarizeDomains(devs)
	require.Len(t, sums, 3)

	assert.Equal(t, "block:b12", sums[0].Domain.String())
	assert.Equal(t, 2, sums[0].Nodes)
	assert.Equal(t, 3, sums[0].Total)
	assert.Equal(t, 3, sums[0].Alloc)
	assert.InDelta(t, 87.0, sums[0].AvgUtil, 0.01)
	assert.Equal(t, 1, sums[0].Faults)
	assert.Equal(t, 1, sums[0].Stragglers)
	assert.Equal(t, 0, sums[0].Zombies)

	assert.Equal(t, "clique:nvl72-a", sums[1].Domain.String())
	assert.Equal(t, 2, sums[1].Nodes)
	assert.Equal(t, 4, sums[1].Total)
	assert.Equal(t, 4, sums[1].Alloc)
	assert.InDelta(t, 74.25, sums[1].AvgUtil, 0.01)
	assert.Equal(t, 1, sums[1].Idle)
	assert.Equal(t, 1, sums[1].Zombies)
	assert.Equal(t, 0, sums[1].Faults)
	assert.Equal(t, 1, sums[1].Stragglers)

	assert.Equal(t, "pool:tiny-pool", sums[2].Domain.String())
	assert.Equal(t, 1, sums[2].Nodes)
	assert.Equal(t, 2, sums[2].Total)
	assert.Equal(t, 0, sums[2].Stragglers)

	// Fleet Summary includes faults, stragglers, and zombies.
	inv := gpu.Inventory{Name: "prod", Devices: devs, Alloc: 9, Total: 9}
	s := gpu.Summarize(inv)
	assert.Equal(t, 1, s.Faults)
	assert.Equal(t, 2, s.Stragglers)
	assert.Equal(t, 1, s.Zombies)
	assert.Equal(t, "alloc 9/9 · util 73% · idle 1 · 1 fault · 2 stragglers · 1 zombie", s.Text())
}

func TestMarkStragglersHealthyTightClusterNoFalsePositives(t *testing.T) {
	dom := gpu.TopologyDomain{Kind: gpu.TopologyUltraServer, ID: "us-1"}
	devs := []gpu.Device{
		{GPUDevice: client.GPUDevice{Node: "n1", Index: "0", Have: client.GPUUtil, Util: 92}, NodeName: "n1", Pod: "ml/p0", Topology: dom},
		{GPUDevice: client.GPUDevice{Node: "n1", Index: "1", Have: client.GPUUtil, Util: 92}, NodeName: "n1", Pod: "ml/p1", Topology: dom},
		{GPUDevice: client.GPUDevice{Node: "n1", Index: "2", Have: client.GPUUtil, Util: 92}, NodeName: "n1", Pod: "ml/p2", Topology: dom},
		{GPUDevice: client.GPUDevice{Node: "n1", Index: "3", Have: client.GPUUtil, Util: 91}, NodeName: "n1", Pod: "ml/p3", Topology: dom},
	}

	gpu.MarkStragglers(devs)
	for i, d := range devs {
		assert.False(t, d.IsStraggler, "device %d should not be flagged in healthy tight cluster", i)
	}
}
