// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

// PodGPU is what a metrics source tells of the GPUs a pod holds.
type PodGPU struct {
	// Devices is the number of GPUs the pod holds that the source reports.
	Devices int
	// Measured is the number of those whose utilization is known, UtilSum the
	// sum of it, in percent.
	Measured int
	UtilSum  float64
	// MemKnown is true if the memory the devices use is known: MemUsed is the
	// sum of it.
	MemKnown bool
	MemUsed  int64
}

// Util returns the mean utilization of the devices it is known of.
func (p *PodGPU) Util() (float64, bool) {
	if p == nil || p.Measured == 0 {
		return 0, false
	}

	return p.UtilSum / float64(p.Measured), true
}

// NodeGPU is what is known of the GPUs of a node.
type NodeGPU struct {
	// Total is the number of GPUs the node can allocate, Alloc the number the
	// pods scheduled on it ask for.
	Total, Alloc int
	// Measured is the number of the node's devices the source reports the
	// utilization of, UtilSum the sum of it, in percent.
	Measured int
	UtilSum  float64
	// MemKnown is true if the memory of the devices is known: MemUsed is what
	// is in use out of MemTotal.
	MemKnown          bool
	MemUsed, MemTotal int64
}

// Util returns the mean utilization of the devices it is known of.
func (n *NodeGPU) Util() (float64, bool) {
	if n == nil || n.Measured == 0 {
		return 0, false
	}

	return n.UtilSum / float64(n.Measured), true
}
