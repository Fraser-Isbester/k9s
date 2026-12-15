// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package gpu

import (
	"fmt"
	"strings"

	"github.com/derailed/k9s/internal/client"
)

// GPU sharing modes reported on Device.SharingMode.
const (
	SharingExclusive  = "exclusive"
	SharingTimeSliced = "time-sliced"
	SharingMPS        = "mps"
	SharingMIG        = "mig"
	SharingFree       = "free"
)

// xidDescriptions maps common NVIDIA XID error codes to human-readable descriptions.
var xidDescriptions = map[int]string{
	31:  "GPU memory page fault (illegal memory access)",
	48:  "Double-bit ECC error (DBE) — uncorrectable memory error",
	63:  "ECC page retirement or row remapping recording event",
	64:  "ECC page retirement or row remapper recording failure",
	74:  "NVLink error — fabric/interconnect link fault",
	79:  "GPU has fallen off the bus",
	92:  "High single-bit ECC error rate",
	94:  "Contained ECC error (affected application terminated)",
	95:  "Uncontained ECC error (GPU reset / node drain required)",
	119: "GSP RPC timeout (GPU System Processor firmware hang)",
}

// XIDDescription returns a concise human-readable description for an NVIDIA XID
// error code. Returns "" for code <= 0.
func XIDDescription(code int) string {
	if code <= 0 {
		return ""
	}
	if desc, ok := xidDescriptions[code]; ok {
		return desc
	}

	return fmt.Sprintf("XID %d hardware error", code)
}

// Diagnose produces a concise 0-token bottleneck or health diagnosis string for
// a GPU device using its fault telemetry, zombie/straggler status, and DCGM
// profiling counters (falling back to coarse GPU_UTIL when profiling is absent).
func Diagnose(d *Device) string {
	if d == nil {
		return ""
	}

	// 1. Hardware faults (highest priority).
	if d.XIDError > 0 {
		return fmt.Sprintf("Hardware fault: XID %d — %s", d.XIDError, XIDDescription(d.XIDError))
	}
	if d.ECCDBE > 0 {
		return fmt.Sprintf("Hardware fault: %d uncorrectable ECC DBE error(s)", d.ECCDBE)
	}
	if d.NVLinkReplayErr > 0 || d.NVLinkCRCErr > 0 {
		return "Hardware fault: NVLink interconnect errors detected"
	}
	if d.ThermalViolation > 0 {
		return "Hardware fault: thermal throttling active"
	}
	if d.PowerViolation > 0 {
		return "Hardware fault: power throttling active"
	}
	if len(d.Faults) > 0 {
		return "Hardware fault: " + strings.Join(d.Faults, ", ")
	}

	// 2. Zombie GPU (allocated to Running pod with near-zero utilization over window).
	if d.IsZombie {
		return "Zombie GPU: allocated to Running pod with near-zero utilization"
	}

	// 3. Topology domain straggler.
	if d.IsStraggler {
		return "Domain straggler: underperforming topology domain peers"
	}

	// 4. Unallocated / free device.
	if len(d.Pods) == 0 && d.Pod == "" {
		return "Idle: unallocated"
	}

	hasSM := d.Have&client.GPUSMActive != 0
	hasTensor := d.Have&client.GPUTensorActive != 0
	hasDRAM := d.Have&client.GPUDRAMActive != 0
	hasUtil := d.Have&client.GPUUtil != 0

	// 5. Compute-bound (healthy).
	if (hasSM && d.SMActive >= 70) || (hasTensor && d.TensorActive >= 60) {
		return "Compute-bound (healthy): high SM/Tensor occupancy"
	}

	// 6. Memory-bandwidth bound (typical LLM decode phase).
	if hasDRAM && d.DRAMActive >= 65 && (!hasSM || d.SMActive < 60) {
		return "Memory-BW bound (decode): high HBM bandwidth, low SM occupancy"
	}

	// 7. Kernel-launch / small-batch bound (high coarse GPU_UTIL, low SM & DRAM).
	if hasUtil && d.Util >= 50 && hasSM && d.SMActive < 30 && (!hasDRAM || d.DRAMActive < 35) {
		return "Kernel-launch / small-batch bound: high GPU_UTIL, low SM & DRAM activity"
	}

	// 8. Idle (allocated, minimal activity).
	if (hasSM && d.SMActive < 5) || (!hasSM && hasUtil && d.Util < 5) {
		return "Idle: minimal GPU activity"
	}

	// 9. Active fallback.
	if hasSM || hasUtil {
		return "Active: normal GPU execution"
	}

	return "Active: telemetry unavailable"
}

// detectSharingMode infers the GPU sharing mode for a device from its MIG
// instance ID, active pod holders, and host node labels.
func detectSharingMode(d *Device, nodeLabels map[string]string) string {
	if len(d.Pods) == 0 && d.Pod == "" {
		return SharingFree
	}
	if d.Instance != "" {
		return SharingMIG
	}
	if len(d.Pods) > 1 {
		if isMPSNode(nodeLabels) {
			return SharingMPS
		}

		return SharingTimeSliced
	}

	return SharingExclusive
}

func isMPSNode(lbls map[string]string) bool {
	if len(lbls) == 0 {
		return false
	}

	return strings.EqualFold(lbls["cloud.google.com/gke-gpu-sharing-strategy"], "mps") ||
		strings.EqualFold(lbls["nvidia.com/gpu.sharing-strategy"], "mps") ||
		strings.EqualFold(lbls["nvidia.com/mps.capable"], "true")
}
