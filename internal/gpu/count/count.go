// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package count tells how many GPUs nodes have and pods ask for, and which
// node an exporter's name for one stands for. It reads objects as the
// informers hold them and imports nothing of k9s, so that whoever counts
// GPUs counts the same.
package count

import (
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// ResourceNames returns the distinct names of the resources that stand for GPUs,
// out of a map of vendors to them.
func ResourceNames(vendors map[string]string) []string {
	names := make([]string, 0, len(vendors))
	for _, n := range vendors {
		names = append(names, n)
	}
	slices.Sort(names)

	return slices.Compact(names)
}

// Allocatable returns the number of GPUs a node object can allocate.
func Allocatable(node map[string]any, res []string) int {
	v, _, _ := unstructured.NestedFieldNoCopy(node, "status", "allocatable")
	alloc, ok := v.(map[string]any)
	if !ok {
		return 0
	}

	var n int
	for _, r := range res {
		n += Whole(alloc[r])
	}

	return n
}

// Requested returns the number of GPUs a pod object asks for: those of its
// containers, or those of its largest init container if they ask for more.
func Requested(pod map[string]any, res []string) int {
	var n, init int
	cc, _, _ := unstructured.NestedFieldNoCopy(pod, "spec", "containers")
	list, _ := cc.([]any)
	for _, c := range list {
		n += containerGPUs(c, res)
	}
	cc, _, _ = unstructured.NestedFieldNoCopy(pod, "spec", "initContainers")
	list, _ = cc.([]any)
	for _, c := range list {
		init = max(init, containerGPUs(c, res))
	}

	return max(n, init)
}

func containerGPUs(c any, res []string) int {
	m, ok := c.(map[string]any)
	if !ok {
		return 0
	}
	rr, _ := m["resources"].(map[string]any)
	reqs, _ := rr["requests"].(map[string]any)
	lims, _ := rr["limits"].(map[string]any)

	var n int
	for _, name := range res {
		// A limit stands for the request that is not given.
		if q, ok := reqs[name]; ok {
			n += Whole(q)
		} else {
			n += Whole(lims[name])
		}
	}

	return n
}

// Whole reads a quantity that counts things: a number, or a string holding a
// whole one, in the notation of Kubernetes quantities or not. It is 0 for
// anything else, a fraction included.
func Whole(v any) int {
	switch x := v.(type) {
	case string:
		s := strings.TrimSpace(x)
		if n, err := strconv.Atoi(s); err == nil {
			return n
		}
		q, err := resource.ParseQuantity(s)
		if err != nil || q.MilliValue()%1000 != 0 {
			return 0
		}

		return int(q.Value())
	case int64:
		return int(x)
	case float64:
		return int(x)
	case int:
		return x
	}

	return 0
}

// Index maps the names an exporter may give the nodes to them: the node
// itself, or the part of its fully qualified name before a dot.
type Index struct {
	// names maps to the node, or to "" for a name that stands for several.
	names map[string]string
}

// NewIndex indexes the given nodes. A node is always known by its own name. A
// shorter name stands for the node whose fully qualified name starts with it
// and a dot, unless it is a node itself or it starts those of several nodes: it
// stands for none then, as to pick one would be to guess.
func NewIndex(nodes []string) *Index {
	idx := &Index{names: make(map[string]string, len(nodes))}
	exact := make(map[string]struct{}, len(nodes))
	for _, n := range nodes {
		idx.names[n] = n
		exact[n] = struct{}{}
	}
	for _, n := range nodes {
		for i := range len(n) {
			if n[i] != '.' || i == 0 {
				continue
			}
			short := n[:i]
			if _, isNode := exact[short]; isNode {
				continue
			}
			if cur, ok := idx.names[short]; !ok {
				idx.names[short] = n
			} else if cur != n {
				idx.names[short] = ""
			}
		}
	}

	return idx
}

// Match returns the node a name stands for, blank if it stands for none.
func (x *Index) Match(name string) string {
	if x == nil {
		return ""
	}

	return x.names[name]
}
