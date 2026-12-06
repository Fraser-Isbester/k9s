// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e

import (
	"github.com/derailed/k9s/internal/fakecluster"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	istioNS     = "istio-system"
	keyNetwork  = "topology.istio.io/network"
	keyRegion   = "topology.kubernetes.io/region"
	keyZone     = "topology.kubernetes.io/zone"
	keyNetworks = "networking.istio.io/v1"
)

var discoveryV1 = schema.GroupVersion{Group: "discovery.k8s.io", Version: "v1"}

// MeshOptions tells what a cluster looks like to Istio.
type MeshOptions struct {
	// Region and Zone label the nodes.
	Region, Zone string
	// Revision is the istiod revision, "default" if blank.
	Revision string
	// NoEastWest leaves the cluster without an east-west gateway.
	NoEastWest bool
}

// SeedMesh makes a cluster a member of an Istio mesh: the root namespace on
// its own network, an istiod that knows the cluster's ID, nodes in a region,
// the networking CRDs and an east-west gateway with one ready endpoint.
func SeedMesh(name string, c *fakecluster.Cluster, o MeshOptions) {
	if o.Revision == "" {
		o.Revision = "default"
	}
	ns := fakecluster.NewObject("v1", "Namespace", "", istioNS)
	ns.SetLabels(map[string]string{keyNetwork: "net-" + name})

	d := fakecluster.NewObject("apps/v1", "Deployment", istioNS, "istiod")
	d.SetLabels(map[string]string{keyApp: "istiod", "istio.io/rev": o.Revision})
	d.Object["spec"] = map[string]any{"template": map[string]any{"spec": map[string]any{
		keyContainers: []any{map[string]any{
			keyName: "discovery", keyImage: "docker.io/istio/pilot:1.22.3",
			"env": []any{map[string]any{keyName: "CLUSTER_ID", "value": name}},
		}},
	}}}

	n1, n2 := meshNode("n1", o.Region, o.Zone), meshNode("n2", o.Region, o.Zone+"x")
	c.Add(ns, d, n1, n2)

	c.AddResource(metav1.APIResource{Name: "endpointslices", Kind: "EndpointSlice", Namespaced: true}, discoveryV1)
	c.AddCRD("networking.istio.io", "v1", "destinationrules", "DestinationRule", true)
	c.AddCRD("networking.istio.io", "v1", "virtualservices", "VirtualService", true)
	if !o.NoEastWest {
		gw := fakecluster.NewObject("v1", "Service", istioNS, "istio-eastwestgateway")
		gw.SetLabels(map[string]string{"istio": "eastwestgateway"})
		gw.Object["status"] = map[string]any{"loadBalancer": map[string]any{"ingress": []any{map[string]any{"ip": "192.0.2.10"}}}}
		c.Add(gw, endpointSlice(istioNS, "istio-eastwestgateway", true))
	}
}

func meshNode(name, region, zone string) *unstructured.Unstructured {
	n := fakecluster.NewObject("v1", "Node", "", name)
	n.SetLabels(map[string]string{keyRegion: region, keyZone: zone})

	return n
}

func endpointSlice(ns, service string, ready ...bool) *unstructured.Unstructured {
	sl := fakecluster.NewObject("discovery.k8s.io/v1", "EndpointSlice", ns, service+"-abc")
	sl.SetLabels(map[string]string{"kubernetes.io/service-name": service})
	eps := make([]any, len(ready))
	for i, r := range ready {
		eps[i] = map[string]any{"nodeName": "n1", "addresses": []any{"10.0.0.1"}, "conditions": map[string]any{keyReady: r}}
	}
	sl.Object["endpoints"] = eps

	return sl
}

// SeedService adds a service with one endpoint per entry of ready, ready as told.
func SeedService(c *fakecluster.Cluster, ns, name string, ready ...bool) {
	c.Add(fakecluster.NewObject("v1", "Namespace", "", ns), fakecluster.NewObject("v1", "Service", ns, name), endpointSlice(ns, name, ready...))
}

// SeedDestinationRule adds a DestinationRule for host, with locality failover
// and outlier detection as told.
func SeedDestinationRule(c *fakecluster.Cluster, ns, name, host string, locality, outlier bool) {
	tp := map[string]any{}
	if locality {
		tp["loadBalancer"] = map[string]any{"localityLbSetting": map[string]any{
			"failover": []any{map[string]any{"from": "us-east-1", "to": "eu-west-1"}},
		}}
	}
	if outlier {
		tp["outlierDetection"] = map[string]any{"consecutive5xxErrors": int64(5)}
	}
	r := fakecluster.NewObject(keyNetworks, "DestinationRule", ns, name)
	r.Object["spec"] = map[string]any{"host": host, "trafficPolicy": tp}
	c.Add(r)
}

// SeedSelectorService adds a service that selects the pods labeled as told,
// with no endpoints of its own.
func SeedSelectorService(c *fakecluster.Cluster, ns, name string, selector map[string]string) {
	sel := make(map[string]any, len(selector))
	for k, v := range selector {
		sel[k] = v
	}
	svc := fakecluster.NewObject("v1", "Service", ns, name)
	svc.Object["spec"] = map[string]any{"selector": sel}
	c.Add(fakecluster.NewObject("v1", "Namespace", "", ns), svc)
}

// SidecarPod returns a running pod with the labels and an Istio sidecar, ready or not.
func SidecarPod(ns, name string, labels map[string]string, ready bool) *unstructured.Unstructured {
	const proxy = "docker.io/istio/proxyv2:1.22.3"

	p := RunningPod(ns, name)
	p.SetLabels(labels)
	spec, _ := p.Object["spec"].(map[string]any)
	st, _ := p.Object["status"].(map[string]any)
	spec[keyContainers] = append(spec[keyContainers].([]any), map[string]any{keyName: "istio-proxy", keyImage: proxy})
	cond := "False"
	if ready {
		cond = "True"
	}
	st["conditions"] = []any{map[string]any{"type": "Ready", "status": cond}}
	st["containerStatuses"] = append(st["containerStatuses"].([]any), map[string]any{
		keyName: "istio-proxy", keyReady: ready, "restartCount": int64(0), keyImage: proxy,
		"state": map[string]any{"running": map[string]any{}},
	})

	return p
}
