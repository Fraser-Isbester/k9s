// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom

import (
	"strings"
	"time"
)

// Profile names a set of default queries, one per kubelet endpoint flavor.
type Profile string

const (
	// CAdvisor uses the kubelet /metrics/cadvisor series. This is the default.
	CAdvisor Profile = "cadvisor"
	// Resource uses the kubelet /metrics/resource series.
	Resource Profile = "resource"
)

// Queries are templates. ${namespace} expands to the namespace matcher (with a
// leading comma, or nothing for all namespaces), ${matchers} to the extra
// matchers (with a leading comma, or nothing), ${selector} to the extra matchers
// as a selector of their own ({...}, or nothing) and ${window} to the rate
// window.
type Queries struct {
	PodCPU, PodMEM, NodeCPU, NodeMEM, NodeAllocCPU, NodeAllocMEM string
}

// Labels are the names of the labels that identify a sample's pod and node.
type Labels struct{ Namespace, Pod, Container, Node string }

const (
	allocCPU = `max by (node) (kube_node_status_allocatable{resource="cpu"${matchers}})`
	allocMEM = `max by (node) (kube_node_status_allocatable{resource="memory"${matchers}})`
)

// DefaultQueries returns the query templates of a profile. Unknown profiles
// get the cadvisor ones.
func DefaultQueries(p Profile) Queries {
	if p == Resource {
		return Queries{
			PodCPU:       `max by (namespace, pod, container) (rate(container_cpu_usage_seconds_total{container!=""${namespace}${matchers}}[${window}]))`,
			PodMEM:       `max by (namespace, pod, container) (container_memory_working_set_bytes{container!=""${namespace}${matchers}})`,
			NodeCPU:      `max by (node) (rate(node_cpu_usage_seconds_total${selector}[${window}]))`,
			NodeMEM:      `max by (node) (node_memory_working_set_bytes${selector})`,
			NodeAllocCPU: allocCPU,
			NodeAllocMEM: allocMEM,
		}
	}

	return Queries{
		PodCPU: `max by (namespace, pod, container) ` +
			`(rate(container_cpu_usage_seconds_total{container!="",container!="POD",image!=""${namespace}${matchers}}[${window}]))`,
		PodMEM:       `max by (namespace, pod, container) (container_memory_working_set_bytes{container!="",container!="POD",image!=""${namespace}${matchers}})`,
		NodeCPU:      `max by (node) (rate(container_cpu_usage_seconds_total{id="/"${matchers}}[${window}]))`,
		NodeMEM:      `max by (node) (container_memory_working_set_bytes{id="/"${matchers}})`,
		NodeAllocCPU: allocCPU,
		NodeAllocMEM: allocMEM,
	}
}

// DefaultLabels returns the label names the default queries produce.
func DefaultLabels() Labels {
	return Labels{Namespace: "namespace", Pod: "pod", Container: "container", Node: "node"}
}

// BuildPodCPU expands the pod CPU template for a namespace ("" or "all": every namespace).
func (q *Queries) BuildPodCPU(ns, matchers string, window time.Duration) string {
	return expand(q.PodCPU, ns, matchers, window)
}

// BuildPodMEM expands the pod memory template for a namespace.
func (q *Queries) BuildPodMEM(ns, matchers string) string {
	return expand(q.PodMEM, ns, matchers, 0)
}

// BuildNodeCPU expands the node CPU template.
func (q *Queries) BuildNodeCPU(matchers string, window time.Duration) string {
	return expand(q.NodeCPU, "", matchers, window)
}

// BuildNodeMEM expands the node memory template.
func (q *Queries) BuildNodeMEM(matchers string) string {
	return expand(q.NodeMEM, "", matchers, 0)
}

// BuildNodeAllocCPU expands the node allocatable CPU template.
func (q *Queries) BuildNodeAllocCPU(matchers string) string {
	return expand(q.NodeAllocCPU, "", matchers, 0)
}

// BuildNodeAllocMEM expands the node allocatable memory template.
func (q *Queries) BuildNodeAllocMEM(matchers string) string {
	return expand(q.NodeAllocMEM, "", matchers, 0)
}

func expand(tpl, ns, matchers string, window time.Duration) string {
	var nsm string
	if ns != "" && ns != "all" {
		nsm = ",namespace=" + Quote(ns)
	}

	return strings.NewReplacer(
		"${namespace}", nsm,
		"${matchers}", moreMatchers(matchers),
		"${selector}", selector(matchers),
		"${window}", duration(window),
	).Replace(tpl)
}
