// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio

import (
	"context"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
)

const (
	gatewayLabel  = "istio"
	eastWestValue = "eastwestgateway"
	meshTLSPort   = 15443
	meshTLSName   = "tls"
)

var (
	svcGVR   = client.SvcGVR.GVR()
	sliceGVR = client.EpsGVR.GVR()
)

// EastWest tells if a cluster can be reached by its peers: it has an
// east-west gateway service in the Istio root namespace, with an external
// address and a ready endpoint.
func EastWest(ctx context.Context, f dao.Factory, rootNS string) (bool, error) {
	dial, err := f.Client().DynDial()
	if err != nil {
		return false, err
	}

	return eastWest(ctx, dial, rootNS)
}

func eastWest(ctx context.Context, dial dynamic.Interface, rootNS string) (bool, error) {
	if rootNS == "" {
		rootNS = DefaultRootNS
	}
	svcs, err := listAll(ctx, dial, svcGVR, rootNS)
	if err != nil {
		return false, err
	}
	var gateways []*unstructured.Unstructured
	for _, s := range svcs {
		if isEastWest(s) && hasAddress(s) {
			gateways = append(gateways, s)
		}
	}
	if len(gateways) == 0 {
		return false, nil
	}

	slcs, err := listAll(ctx, dial, sliceGVR, rootNS)
	if err != nil {
		return false, err
	}
	for _, g := range gateways {
		for _, sl := range slcs {
			if sl.GetLabels()[serviceNameKey] != g.GetName() {
				continue
			}
			eps, _, _ := unstructured.NestedSlice(sl.Object, "endpoints")
			for _, e := range eps {
				em, _ := e.(map[string]any)
				if ready, ok, _ := unstructured.NestedBool(em, "conditions", "ready"); !ok || ready {
					return true, nil
				}
			}
		}
	}

	return false, nil
}

// isEastWest tells if a service is an east-west gateway: it says so, or it
// belongs to a network and serves the mesh TLS port.
func isEastWest(s *unstructured.Unstructured) bool {
	lbl := s.GetLabels()
	if lbl[gatewayLabel] == eastWestValue {
		return true
	}
	if lbl[networkLabel] == "" {
		return false
	}
	ports, _, _ := unstructured.NestedSlice(s.Object, "spec", "ports")
	for _, p := range ports {
		pm, _ := p.(map[string]any)
		if n, _ := pm["name"].(string); n == meshTLSName {
			return true
		}
		if n, ok := pm["port"].(int64); ok && n == meshTLSPort {
			return true
		}
	}

	return false
}

// hasAddress tells if a service can be reached from outside the cluster: by
// an address of its load balancer, or by an external IP it is given.
func hasAddress(s *unstructured.Unstructured) bool {
	if ips, _, _ := unstructured.NestedSlice(s.Object, "spec", "externalIPs"); len(ips) > 0 {
		return true
	}
	ing, _, _ := unstructured.NestedSlice(s.Object, "status", "loadBalancer", "ingress")
	for _, i := range ing {
		im, _ := i.(map[string]any)
		if ip, _ := im["ip"].(string); ip != "" {
			return true
		}
		if h, _ := im["hostname"].(string); h != "" {
			return true
		}
	}

	return false
}
