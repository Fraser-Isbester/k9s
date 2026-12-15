// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package gpu

import (
	"math"
	"slices"
	"strings"

	"github.com/derailed/k9s/internal/client"
	v1 "k8s.io/api/core/v1"
)

// TopologyKind identifies the type of accelerator topology grouping detected on a node.
type TopologyKind string

const (
	// TopologyClique is an NVL72 / NVIDIA IMEX clique domain.
	TopologyClique TopologyKind = "clique"
	// TopologyBlock is a GKE topology block or subblock domain.
	TopologyBlock TopologyKind = "block"
	// TopologyUltraServer is an AWS UltraServer domain.
	TopologyUltraServer TopologyKind = "ultraserver"
	// TopologyRack is a rack or island topology domain.
	TopologyRack TopologyKind = "rack"
	// TopologyPool is a nodepool, nodegroup, or agentpool domain.
	TopologyPool TopologyKind = "pool"
	// TopologyZone is a zone + instance-type fallback domain.
	TopologyZone TopologyKind = "zone"
	// TopologyUnknown is used when no topology labels are present.
	TopologyUnknown TopologyKind = "unknown"
)

// Well-known accelerator resource names across vendors.
const (
	ResourceNvidiaGPU       = "nvidia.com/gpu"
	ResourceNvidiaGPUShared = "nvidia.com/gpu.shared"
	ResourceAMDGPU          = "amd.com/gpu"
	ResourceHabanaGaudi     = "habana.ai/gaudi"
	ResourceGoogleTPU       = "google.com/tpu"
	ResourceIntelGPU        = "gpu.intel.com/i915"
)

// DefaultAcceleratorResources lists the standard multi-vendor accelerator
// Kubernetes extended resource names.
var DefaultAcceleratorResources = []string{
	ResourceNvidiaGPU,
	ResourceNvidiaGPUShared,
	ResourceAMDGPU,
	ResourceHabanaGaudi,
	ResourceGoogleTPU,
	ResourceIntelGPU,
}

// Vendor names for multi-vendor accelerators.
const (
	VendorNVIDIA = "nvidia"
	VendorAMD    = "amd"
	VendorHabana = "habana"
	VendorGoogle = "google"
	VendorIntel  = "intel"
)

// TopologyDomain describes the accelerator topology domain a node belongs to.
type TopologyDomain struct {
	Kind        TopologyKind `json:"kind"`
	ID          string       `json:"id"`
	Accelerator string       `json:"accelerator,omitempty"`
	Vendor      string       `json:"vendor,omitempty"`
}

// String formats the topology domain concisely (e.g. "clique:nvl72-a",
// "block:b12", "ultraserver:us-4", "pool:h100-pool"). Returns "" if unknown.
func (t TopologyDomain) String() string {
	if t.ID == "" || t.Kind == "" || t.Kind == TopologyUnknown {
		return ""
	}

	return string(t.Kind) + ":" + t.ID
}

// Key returns a stable grouping key for the topology domain.
func (t TopologyDomain) Key() string {
	if s := t.String(); s != "" {
		return s
	}

	return string(TopologyUnknown)
}

// VendorForResource returns the normalized vendor name for a Kubernetes
// accelerator resource name, or "" if unrecognized.
func VendorForResource(res string) string {
	switch {
	case res == ResourceNvidiaGPU || res == ResourceNvidiaGPUShared || strings.HasPrefix(res, "nvidia.com/"):
		return VendorNVIDIA
	case res == ResourceAMDGPU || strings.HasPrefix(res, "amd.com/"):
		return VendorAMD
	case res == ResourceHabanaGaudi || strings.HasPrefix(res, "habana.ai/"):
		return VendorHabana
	case res == ResourceGoogleTPU || strings.HasPrefix(res, "google.com/tpu"):
		return VendorGoogle
	case res == ResourceIntelGPU || strings.HasPrefix(res, "gpu.intel.com/"):
		return VendorIntel
	default:
		return ""
	}
}

// DetectTopologyDomain auto-detects a node's accelerator TopologyDomain from
// its Kubernetes labels and optional allocatable resource counts in priority
// order:
//  1. NVL72 / IMEX clique (nvidia.com/gpu.clique, nvidia.com/imex-domain)
//  2. GKE topology block/subblock (cloud.google.com/gce-topology-subblock, cloud.google.com/gce-topology-block)
//  3. AWS UltraServer (topology.k8s.aws/ultraserver-id)
//  4. Rack / Island (topology.kubernetes.io/rack, topology.k8s.io/rack)
//  5. Nodepool / Nodegroup (cloud.google.com/gke-nodepool, karpenter.sh/nodepool, eks.amazonaws.com/nodegroup, kubernetes.azure.com/agentpool)
//  6. Zone + InstanceType fallback (topology.kubernetes.io/zone + node.kubernetes.io/instance-type)
func DetectTopologyDomain(lbls map[string]string, allocatable map[string]int) TopologyDomain {
	dom := TopologyDomain{Kind: TopologyUnknown}
	dom.Vendor, dom.Accelerator = detectVendorAndAccelerator(lbls, allocatable)

	switch {
	case firstLabel(lbls, "nvidia.com/gpu.clique", "nvidia.com/imex-domain") != "":
		dom.Kind = TopologyClique
		dom.ID = firstLabel(lbls, "nvidia.com/gpu.clique", "nvidia.com/imex-domain")
	case firstLabel(lbls, "cloud.google.com/gce-topology-subblock", "cloud.google.com/gce-topology-block") != "":
		dom.Kind = TopologyBlock
		dom.ID = firstLabel(lbls, "cloud.google.com/gce-topology-subblock", "cloud.google.com/gce-topology-block")
	case lbls["topology.k8s.aws/ultraserver-id"] != "":
		dom.Kind = TopologyUltraServer
		dom.ID = lbls["topology.k8s.aws/ultraserver-id"]
	case firstLabel(lbls, "topology.kubernetes.io/rack", "topology.k8s.io/rack") != "":
		dom.Kind = TopologyRack
		dom.ID = firstLabel(lbls, "topology.kubernetes.io/rack", "topology.k8s.io/rack")
	case firstLabel(lbls,
		"cloud.google.com/gke-nodepool",
		"karpenter.sh/nodepool",
		"eks.amazonaws.com/nodegroup",
		"kubernetes.azure.com/agentpool",
	) != "":
		dom.Kind = TopologyPool
		dom.ID = firstLabel(lbls,
			"cloud.google.com/gke-nodepool",
			"karpenter.sh/nodepool",
			"eks.amazonaws.com/nodegroup",
			"kubernetes.azure.com/agentpool",
		)
	default:
		zone := firstLabel(lbls, "topology.kubernetes.io/zone", "failure-domain.beta.kubernetes.io/zone")
		inst := firstLabel(lbls, "node.kubernetes.io/instance-type", "beta.kubernetes.io/instance-type")
		switch {
		case zone != "" && inst != "":
			dom.Kind = TopologyZone
			dom.ID = zone + "/" + inst
		case zone != "":
			dom.Kind = TopologyZone
			dom.ID = zone
		case inst != "":
			dom.Kind = TopologyZone
			dom.ID = inst
		}
	}

	return dom
}

func detectVendorAndAccelerator(lbls map[string]string, allocatable map[string]int) (vendor, accel string) {
	// Check allocatable extended resources first in deterministic priority order.
	for _, res := range DefaultAcceleratorResources {
		if allocatable[res] > 0 {
			vendor = VendorForResource(res)
			break
		}
	}
	// Check any additional custom accelerator resource in allocatable.
	if vendor == "" && len(allocatable) > 0 {
		keys := make([]string, 0, len(allocatable))
		for k, v := range allocatable {
			if v > 0 {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		for _, k := range keys {
			if v := VendorForResource(k); v != "" {
				vendor = v
				break
			}
		}
	}

	// Detect accelerator product name from well-known node labels.
	accel = firstLabel(lbls,
		"nvidia.com/gpu.product",
		"cloud.google.com/gke-accelerator",
		"cloud.google.com/gke-tpu-accelerator",
		"amd.com/gpu.product-name",
		"habana.ai/gaudi.type",
	)

	// Infer vendor from labels if not already set from allocatable resources.
	if vendor == "" {
		switch {
		case lbls["nvidia.com/gpu.product"] != "" || lbls["nvidia.com/gpu.clique"] != "" || lbls["nvidia.com/imex-domain"] != "":
			vendor = VendorNVIDIA
		case lbls["cloud.google.com/gke-tpu-accelerator"] != "" || lbls["cloud.google.com/gke-tpu-topology"] != "":
			vendor = VendorGoogle
		case lbls["amd.com/gpu.product-name"] != "":
			vendor = VendorAMD
		case lbls["habana.ai/gaudi.type"] != "":
			vendor = VendorHabana
		case strings.Contains(strings.ToLower(accel), "nvidia") || strings.Contains(strings.ToLower(accel), "h100") || strings.Contains(strings.ToLower(accel), "b200") || strings.Contains(strings.ToLower(accel), "a100"):
			vendor = VendorNVIDIA
		case strings.Contains(strings.ToLower(accel), "tpu"):
			vendor = VendorGoogle
		case strings.Contains(strings.ToLower(accel), "mi300") || strings.Contains(strings.ToLower(accel), "amd"):
			vendor = VendorAMD
		case strings.Contains(strings.ToLower(accel), "gaudi"):
			vendor = VendorHabana
		}
	}

	if accel == "" {
		accel = firstLabel(lbls, "node.kubernetes.io/instance-type")
	}

	return vendor, accel
}

// ExtractPodDRAClaims extracts Dynamic Resource Allocation (DRA) ResourceClaim
// names referenced by a pod via spec.resourceClaims or DRA annotations.
func ExtractPodDRAClaims(po *v1.Pod) []string {
	if po == nil {
		return nil
	}
	var claims []string
	add := func(name string) {
		name = strings.TrimSpace(name)
		if name != "" && !slices.Contains(claims, name) {
			claims = append(claims, name)
		}
	}
	for i := range po.Spec.ResourceClaims {
		rc := &po.Spec.ResourceClaims[i]
		switch {
		case rc.ResourceClaimName != nil && *rc.ResourceClaimName != "":
			add(*rc.ResourceClaimName)
		case rc.ResourceClaimTemplateName != nil && *rc.ResourceClaimTemplateName != "":
			add(*rc.ResourceClaimTemplateName)
		default:
			add(rc.Name)
		}
	}
	for _, key := range []string{
		"resource.k8s.io/resource-claim",
		"resource.k8s.io/resource-claims",
		"dra.k8s.io/claim",
	} {
		if raw := po.Annotations[key]; raw != "" {
			for _, part := range strings.Split(raw, ",") {
				add(part)
			}
		}
	}
	slices.Sort(claims)

	return claims
}

// DetectNodeDRADriver returns a DRA driver name advertised on node labels, if any.
func DetectNodeDRADriver(lbls map[string]string) string {
	return firstLabel(lbls,
		"resource.k8s.io/driver",
		"dra.k8s.io/driver",
	)
}

func firstLabel(lbls map[string]string, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(lbls[k]); v != "" {
			return v
		}
	}

	return ""
}

const (
	stragglerMinPeers = 3
	stragglerSigma    = 2.0
	// stragglerMinDrop prevents false positives when a healthy domain has near-zero
	// variance (e.g. peers at 92% and one device at 91%).
	stragglerMinDrop = 5.0
)

// MarkStragglers flags straggler devices within each topology domain that has
// at least 3 active devices. A device is flagged as a straggler if:
//  1. Its utilization is more than 2 standard deviations below its domain peers'
//     mean utilization (using leave-one-out peer statistics, with at least a 5%
//     drop below the peer mean), OR
//  2. It has active hardware faults while its domain peers are healthy (at least
//     2 fault-free peers in the domain).
func MarkStragglers(devs []Device) {
	// Reset straggler flags first so MarkStragglers is idempotent.
	for i := range devs {
		devs[i].IsStraggler = false
	}

	byDomain := make(map[string][]int)
	for i := range devs {
		d := &devs[i]
		if d.Topology.ID == "" || d.Topology.Kind == "" || d.Topology.Kind == TopologyUnknown {
			continue
		}
		// Active device: has telemetry or is allocated to a pod.
		if d.AllocOnly && d.Pod == "" {
			continue
		}
		k := d.Topology.Key()
		byDomain[k] = append(byDomain[k], i)
	}

	for _, idxs := range byDomain {
		if len(idxs) < stragglerMinPeers {
			continue
		}

		// Collect devices with utilization telemetry and count healthy devices.
		var (
			utilIdxs     []int
			healthyCount int
		)
		for _, idx := range idxs {
			d := &devs[idx]
			if d.Have&client.GPUUtil != 0 && !d.AllocOnly {
				utilIdxs = append(utilIdxs, idx)
			}
			if len(d.Faults) == 0 {
				healthyCount++
			}
		}

		// Rule 1: Utilization > 2σ below leave-one-out peer mean (>=3 measured devices).
		if len(utilIdxs) >= stragglerMinPeers {
			for _, idx := range utilIdxs {
				peerMean, peerStd := peerUtilStats(devs, utilIdxs, idx)
				u := devs[idx].Util
				if peerMean-u >= stragglerMinDrop && u < peerMean-stragglerSigma*peerStd {
					devs[idx].IsStraggler = true
				}
			}
		}

		// Rule 2: Hardware faults while peers are healthy (>=2 healthy peers in domain).
		if healthyCount >= stragglerMinPeers-1 {
			for _, idx := range idxs {
				if len(devs[idx].Faults) > 0 {
					devs[idx].IsStraggler = true
				}
			}
		}
	}
}

func peerUtilStats(devs []Device, idxs []int, exclude int) (mean, stddev float64) {
	var (
		sum float64
		n   int
	)
	for _, idx := range idxs {
		if idx == exclude {
			continue
		}
		sum += devs[idx].Util
		n++
	}
	if n == 0 {
		return 0, 0
	}
	mean = sum / float64(n)

	var sq float64
	for _, idx := range idxs {
		if idx == exclude {
			continue
		}
		diff := devs[idx].Util - mean
		sq += diff * diff
	}
	stddev = math.Sqrt(sq / float64(n))

	return mean, stddev
}

// DomainSummary aggregates GPU fleet metrics for a single TopologyDomain.
type DomainSummary struct {
	Domain     TopologyDomain `json:"domain"`
	Nodes      int            `json:"nodes"`
	Total      int            `json:"total"`
	Alloc      int            `json:"alloc"`
	Measured   int            `json:"measured"`
	AvgUtil    float64        `json:"avgUtil"`
	Idle       int            `json:"idle"`
	Zombies    int            `json:"zombies"`
	Faults     int            `json:"faults"`
	Stragglers int            `json:"stragglers"`
}

// SummarizeDomains aggregates devices by TopologyDomain, sorted by Domain.Key().
func SummarizeDomains(devs []Device) []DomainSummary {
	type acc struct {
		sum     DomainSummary
		utilSum float64
		nodes   map[string]struct{}
	}
	byKey := make(map[string]*acc)
	var keys []string

	for i := range devs {
		d := &devs[i]
		dom := d.Topology
		if dom.Kind == "" {
			dom.Kind = TopologyUnknown
		}
		k := dom.Key()
		a, ok := byKey[k]
		if !ok {
			a = &acc{
				sum:   DomainSummary{Domain: dom},
				nodes: make(map[string]struct{}),
			}
			byKey[k] = a
			keys = append(keys, k)
		}
		if a.sum.Domain.Accelerator == "" && dom.Accelerator != "" {
			a.sum.Domain.Accelerator = dom.Accelerator
		}
		if a.sum.Domain.Vendor == "" && dom.Vendor != "" {
			a.sum.Domain.Vendor = dom.Vendor
		}
		if n := nodeOf(d); n != "" {
			a.nodes[n] = struct{}{}
		}
		a.sum.Total++
		if d.Pod != "" {
			a.sum.Alloc++
		}
		if d.Have&client.GPUUtil != 0 && !d.AllocOnly {
			a.sum.Measured++
			a.utilSum += d.Util
		}
		if d.Idle == Idle {
			a.sum.Idle++
		}
		if d.IsZombie {
			a.sum.Zombies++
		}
		if len(d.Faults) > 0 {
			a.sum.Faults++
		}
		if d.IsStraggler {
			a.sum.Stragglers++
		}
	}

	slices.Sort(keys)
	out := make([]DomainSummary, 0, len(keys))
	for _, k := range keys {
		a := byKey[k]
		a.sum.Nodes = len(a.nodes)
		if a.sum.Measured > 0 {
			a.sum.AvgUtil = a.utilSum / float64(a.sum.Measured)
		}
		out = append(out, a.sum)
	}

	return out
}
