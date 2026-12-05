// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

// Package e2e drives the real k9s binary in a terminal against in-process
// fake clusters. The harness builds the binary once per test process, runs it
// inside a private tmux server and exposes the rendered screen, so scenarios
// can assert on what a user sees and on what the clusters received.
//
// It is meant for tests and for the fleetlab tool only and must not be
// imported from production code. Everything is behind the e2e build tag.
package e2e

import (
	"fmt"
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/fakecluster"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	keyName       = "name"
	keyImage      = "image"
	keyContainers = "containers"
	keyApp        = "app"
	keyReady      = "ready"
	containerName = "main"
)

var defaultNames = []string{"alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel"}

// ClusterSpec describes one fake cluster.
type ClusterSpec struct {
	// Name is the cluster and kube context name.
	Name string
}

// Lab is a set of fake clusters and the kubeconfig reaching them.
type Lab struct {
	// Kubeconfig is the path of a kubeconfig with one context per cluster. The
	// first cluster is the current context.
	Kubeconfig string

	order    []string
	clusters map[string]*fakecluster.Cluster
}

// NewLab starts the clusters. They are closed when t completes.
func NewLab(t testing.TB, specs []ClusterSpec) *Lab {
	t.Helper()

	l := &Lab{clusters: make(map[string]*fakecluster.Cluster, len(specs))}
	cc := make([]*fakecluster.Cluster, 0, len(specs))
	for _, s := range specs {
		if _, ok := l.clusters[s.Name]; ok {
			t.Fatalf("e2e: duplicate cluster %q", s.Name)
		}
		c := fakecluster.New(t, fakecluster.Options{Name: s.Name})
		l.clusters[s.Name] = c
		l.order = append(l.order, s.Name)
		cc = append(cc, c)
	}
	l.Kubeconfig = fakecluster.Kubeconfig(t, cc...)

	return l
}

// SpecsFor returns n specs named alpha, bravo, charlie and so on.
func SpecsFor(n int) []ClusterSpec {
	specs := make([]ClusterSpec, n)
	for i := range specs {
		if i < len(defaultNames) {
			specs[i].Name = defaultNames[i]
		} else {
			specs[i].Name = fmt.Sprintf("cluster-%d", i+1)
		}
	}

	return specs
}

// Names returns the cluster names in creation order.
func (l *Lab) Names() []string { return append([]string(nil), l.order...) }

// Cluster returns the named fake cluster, failing the test if it is unknown.
func (l *Lab) Cluster(t testing.TB, name string) *fakecluster.Cluster {
	t.Helper()

	c, ok := l.clusters[name]
	if !ok {
		t.Fatalf("e2e: no cluster %q, have %v", name, l.order)
	}

	return c
}

// Each calls fn for every cluster in creation order.
func (l *Lab) Each(fn func(name string, c *fakecluster.Cluster)) {
	for _, n := range l.order {
		fn(n, l.clusters[n])
	}
}

// Writes returns the requests with the given method that the named cluster
// received on a path starting with prefix, e.g. "DELETE" and
// "/api/v1/namespaces/default/pods/".
func (l *Lab) Writes(t testing.TB, cluster, method, prefix string) []fakecluster.Request {
	t.Helper()

	var out []fakecluster.Request
	for _, r := range l.Cluster(t, cluster).Requests() {
		if r.Method == method && strings.HasPrefix(r.Path, prefix) {
			out = append(out, r)
		}
	}

	return out
}

// SeedPods adds n running pods named prefix-1..prefix-n to the namespace.
func SeedPods(c *fakecluster.Cluster, ns, prefix string, n int) {
	for i := 1; i <= n; i++ {
		c.Add(RunningPod(ns, fmt.Sprintf("%s-%d", prefix, i)))
	}
}

// RunningPod returns a pod with one ready container.
func RunningPod(ns, name string) *unstructured.Unstructured {
	p := fakecluster.Pod(ns, name)
	p.Object["spec"] = map[string]any{
		"nodeName":    "node-1",
		keyContainers: []any{map[string]any{keyName: containerName, keyImage: "busybox:1.36"}},
	}
	p.Object["status"] = map[string]any{
		"phase": "Running",
		"podIP": "10.0.0.1",
		"containerStatuses": []any{map[string]any{
			keyName: containerName, keyReady: true, "restartCount": int64(0), keyImage: "busybox:1.36",
			"state": map[string]any{"running": map[string]any{}},
		}},
	}

	return p
}

// SeedDeployments adds n deployments named prefix-1..prefix-n running image.
func SeedDeployments(c *fakecluster.Cluster, ns, prefix, image string, n int) {
	for i := 1; i <= n; i++ {
		c.Add(Deployment(ns, fmt.Sprintf("%s-%d", prefix, i), image))
	}
}

// Deployment returns a one-replica deployment running image.
func Deployment(ns, name, image string) *unstructured.Unstructured {
	d := fakecluster.NewObject("apps/v1", "Deployment", ns, name)
	d.Object["spec"] = map[string]any{
		"replicas": int64(1),
		"selector": map[string]any{"matchLabels": map[string]any{keyApp: name}},
		"template": map[string]any{
			"metadata": map[string]any{"labels": map[string]any{keyApp: name}},
			"spec":     map[string]any{keyContainers: []any{map[string]any{keyName: containerName, keyImage: image}}},
		},
	}
	d.Object["status"] = map[string]any{"replicas": int64(1), "readyReplicas": int64(1), "availableReplicas": int64(1)}

	return d
}

// SeedNamespaces adds namespaces to the cluster.
func SeedNamespaces(c *fakecluster.Cluster, names ...string) {
	for _, n := range names {
		c.Add(fakecluster.NewObject("v1", "Namespace", "", n))
	}
}
